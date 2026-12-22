package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// sqlArgs collects the arguments of a statement built from optional parts.
type sqlArgs []any

// add appends value and returns its placeholder.
func (a *sqlArgs) add(value any) string {
	*a = append(*a, value)
	return fmt.Sprintf("$%d", len(*a)) //nolint:nilaway // a nil slice variable is addressable, so the pointer receiver is never nil
}

// runStatusColumns are the fields a status change may write, by the column they write. A field
// with no column adds to another or to the statement: next_retry_before_expiry holds the wake
// time of next_retry_at at or before the run's expiry while that is ahead, for a move of one run.
// The heartbeat belongs to the attempt, not to the run, so a status change ignores it.
var runStatusColumns = map[string]string{
	fieldAttempt:               fieldAttempt,
	fieldRetryingSince:         fieldRetryingSince,
	fieldDeclaredError:         fieldDeclaredError,
	fieldPayload:               fieldPayload,
	fieldResult:                fieldResult,
	fieldResultRef:             fieldResultRef,
	fieldError:                 fieldError,
	fieldFailureReason:         fieldFailureReason,
	fieldTriggeredBy:           fieldTriggeredBy,
	fieldScheduledAt:           fieldScheduledAt,
	fieldStartedAt:             fieldStartedAt,
	fieldFinishedAt:            fieldFinishedAt,
	"heartbeat_at":             "",
	fieldNextRetryAt:           fieldNextRetryAt,
	"next_retry_before_expiry": "",
	fieldExpiresAt:             fieldExpiresAt,
	fieldDispatchTrace:         fieldDispatchTrace,
	fieldPipelineStepRunID:     fieldPipelineStepRunID,
	fieldDebugMode:             fieldDebugMode,
	"continuation_of":          "continued_from_run_id",
	fieldLineageDepth:          fieldLineageDepth,
	fieldPriority:              fieldPriority,
	fieldMetadata:              fieldMetadata,
}

func validateRunStatusFields(fields map[string]any) error {
	keys := lo.Keys(fields)
	sort.Strings(keys)
	for _, key := range keys {
		if _, ok := runStatusColumns[key]; !ok {
			return &domain.FieldError{Field: key}
		}
	}
	return nil
}

// checkRunStatusFields is checkRunStatusMove with the failure reason among fields.
func checkRunStatusFields(from, to domain.RunStateName, fields map[string]any) error {
	reason := domain.FailureReasonNone
	if value, present := fields[fieldFailureReason]; present {
		typed, ok := value.(domain.FailureReason)
		if !ok {
			return fmt.Errorf("invalid status transition: failure_reason must be a domain.FailureReason, got %T", value)
		}
		reason = typed
	}
	return checkRunStatusMove(from, to, reason)
}

// checkRunStatusMove checks a move against the move table together with the
// failure reason the caller records on it.
func checkRunStatusMove(from, to domain.RunStateName, reason domain.FailureReason) error {
	if _, err := domain.TransitionRun(from, to, reason); err != nil {
		return fmt.Errorf("invalid status transition: %w", err)
	}
	return nil
}

func runStatusValue(key string, value any) (any, error) {
	switch typed := value.(type) {
	case json.RawMessage:
		return dbscan.NilIfEmptyRawMessage(typed), nil
	case string:
		if key == fieldError || key == "continuation_of" || key == fieldPipelineStepRunID {
			return dbscan.NilIfEmptyString(typed), nil
		}
		return typed, nil
	case *domain.ExecutionTrace:
		if typed == nil {
			return nil, nil //nolint:nilnil // A nil value is SQL NULL.
		}
		return marshalRunField(key, typed)
	case domain.ExecutionTrace:
		return marshalRunField(key, typed)
	case *domain.DeclaredError:
		if typed == nil {
			return nil, nil //nolint:nilnil // A nil value is SQL NULL.
		}
		return marshalRunField(key, typed)
	default:
		return runRefValue(key, value)
	}
}

func runRefValue(key string, value any) (any, error) {
	ref, ok := value.(*domain.ValueRef)
	if !ok {
		return value, nil
	}
	if ref == nil {
		return nil, nil //nolint:nilnil // A nil value is SQL NULL.
	}
	return marshalRunField(key, ref)
}

func marshalRunField(key string, value any) (any, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshal %s: %w", key, err)
	}
	return encoded, nil
}

// runReleaseClaimSet ends the claim of a run that stops running, so whoever held it can write
// the run no more.
const runReleaseClaimSet = "ready_generation = r.ready_generation + 1"

// releasesRunClaim reports whether a move into to ends the claim of the run's holder.
func releasesRunClaim(to domain.RunStateName) bool {
	return to == domain.RunStateQueued || to == domain.RunStateWaiting || to == domain.RunStatePaused
}

// runStatusSets returns the SET list of a move of runs r into state to.
func runStatusSets(args *sqlArgs, to domain.RunStateName, fields map[string]any) ([]string, error) {
	sets := []string{"state = " + args.add(to)}
	reason, _ := fields[fieldFailureReason].(domain.FailureReason)
	sets = append(sets, "failure_reason = "+args.add(dbscan.NilIfEmptyString(string(reason))))

	keys := lo.Keys(fields)
	sort.Strings(keys)
	for _, key := range keys {
		column := runStatusColumns[key]
		if column == "" || key == fieldFailureReason || (key == fieldFinishedAt && to.IsFinal()) ||
			(key == fieldStartedAt && to == domain.RunStateRunning) {
			continue
		}
		set, err := runFieldSet(args, column, key, fields)
		if err != nil {
			return nil, err
		}
		sets = append(sets, set)
	}
	// The declared error belongs to the error text, so a text that comes without one clears it.
	_, writesError := fields[fieldError]
	if _, declares := fields[fieldDeclaredError]; writesError && !declares {
		sets = append(sets, "declared_error = NULL")
	}
	return append(sets, runStateSets(args, to, fields)...), nil
}

// runFieldSet returns the SET term that writes the move field key to column.
func runFieldSet(args *sqlArgs, column, key string, fields map[string]any) (string, error) {
	if key == fieldNextRetryAt {
		delay, err := dueDelayOf(fields[key])
		if err != nil {
			return "", fmt.Errorf("move field %s: %w", key, err)
		}
		due := "now() + " + args.add(delay) + "::interval"
		if capped, _ := fields["next_retry_before_expiry"].(bool); capped {
			// The expiry is a time the database stamped, so the wake time is held to it here:
			// a process that compared the two would compare two clocks.
			due = "CASE WHEN r.expires_at > now() THEN LEAST(" + due + ", r.expires_at) ELSE " + due + " END"
		}
		return "next_retry_at = " + due, nil
	}
	value, err := runStatusValue(key, fields[key])
	if err != nil {
		return "", err
	}
	if key == fieldMetadata {
		if annotations, ok := value.(map[string]string); ok {
			encoded, err := marshalRunField(key, annotations)
			if err != nil {
				return "", err
			}
			return "metadata = r.metadata || " + args.add(encoded) + "::jsonb", nil
		}
	}
	return column + " = " + args.add(value), nil
}

// runStateSets returns the SET terms that entering state to adds.
func runStateSets(args *sqlArgs, to domain.RunStateName, fields map[string]any) []string {
	switch {
	case to == domain.RunStateQueued:
		return []string{"ready_generation = r.ready_generation + 1", "queued_at = now()"}
	case to == domain.RunStateWaiting || to == domain.RunStatePaused:
		return []string{runReleaseClaimSet}
	case to == domain.RunStateRunning:
		return []string{"started_at = COALESCE(" + args.add(fields[fieldStartedAt]) + "::timestamptz, r.started_at, now())"}
	case to.IsFinal():
		sets := []string{"finished_at = COALESCE(" + args.add(fields[fieldFinishedAt]) + "::timestamptz, r.finished_at, now())"}
		if _, set := fields[fieldNextRetryAt]; !set {
			sets = append(sets, "next_retry_at = NULL")
		}
		return sets
	}
	return nil
}

// runReleaseSets returns the SET terms of a release before the first start. The run waited for its
// job dependencies, which takes none of its start window.
func runReleaseSets(ctx context.Context, id string, to domain.RunStateName) []string {
	if to != domain.RunStateQueued || !runMustBeUnstarted(ctx, id) {
		return nil
	}
	return []string{"expires_at = " + runWindowFrom("now()")}
}

// moveRun applies one compare-and-set move. It reports false when the run is not in the state,
// attempt or claim the caller saw.
//
//nolint:maintidx // One compare-and-set statement built clause by clause.
func (q *Queries) moveRun(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any, attempt *int, within *runTenant) (bool, error) {
	var args sqlArgs
	idArg := args.add(id)
	// state-ok: the first condition names the run by id.
	//
	// A pipeline run is moved by its own writer: it has no slot, no attempt and other events.
	where := []string{"r.id = " + idArg, "r.state = " + args.add(from), "r.kind <> 'pipeline'"}
	if attempt != nil {
		where = append(where, "r.attempt = "+args.add(*attempt))
	}
	generation, held := runClaimGeneration(ctx, id)
	if held {
		where = append(where, "r.ready_generation = "+args.add(generation))
	}
	if within != nil {
		project, environment := args.add(within.projectID), args.add(within.environmentID)
		where = append(where, "r.project_id = "+project, liveProject(project),
			"("+environment+"::text = '' OR r.environment_id = NULLIF("+environment+"::text, '')::uuid)")
	}
	if runMustBeUnstarted(ctx, id) {
		where = append(where, "r.started_at IS NULL")
	}
	var with []string
	// A move that ends the run takes the counter of the parent that awaits it before the run's
	// own row, as a spawn does and as a set move that holds the parent does.
	if endsUnfinishedRun(to) {
		with = append(with, runChildEndCounters("SELECT "+idArg+"::uuid AS id"))
		where = append(where, runChildEndCounterGate)
	}
	// Locking the open attempt orders this move after a heartbeat in flight, which then no
	// longer matches the one the caller saw. The run is locked first, as every move locks it.
	lastBeat, onSilence := runSilentSince(ctx, id)
	if onSilence {
		// run-kinds: job, workflow, agent, external. The conditions leave out a pipeline run.
		with = append(with,
			"held AS (\n\tSELECT r.id FROM runs r WHERE "+strings.Join(where, " AND ")+"\n\tFOR UPDATE\n)",
			"silent AS (\n\tSELECT a.run_id FROM run_attempts a WHERE a.run_id IN (SELECT id FROM held)"+
				" AND a.outcome IS NULL AND a.heartbeat_at IS NOT DISTINCT FROM "+args.add(lastBeat)+
				"::timestamptz\n\tFOR NO KEY UPDATE\n)")
		where = append(where, "EXISTS (SELECT 1 FROM silent)")
	}
	sets, err := runStatusSets(&args, to, fields)
	if err != nil {
		return false, err
	}
	sets = append(sets, runReleaseSets(ctx, id, to)...)
	// run-kinds: job, workflow, agent, external. The conditions leave out a pipeline run.
	with = append(with, "moved AS (\n\tUPDATE runs r SET "+strings.Join(sets, ", ")+
		"\n\tWHERE "+strings.Join(where, " AND ")+
		"\n\tRETURNING old.state AS from_state, r.*\n)")
	effects := RunMoveEffects(RunNoLease)
	if to.IsFinal() {
		effects += ",\n" + runChargeEffect("moved m") +
			",\n" + runJobWebhookEffect("moved m", args.add(q.jobWebhookAttempts())+"::int")
	}
	if to != domain.RunStateRunning && !runMoveIsFenced(generation, onSilence) {
		effects += runLateClaimEffect
	}
	query := "WITH " + strings.Join(with, ",\n") + effects + "\nSELECT count(*) FROM moved"

	var moved int
	if err := q.db.QueryRow(ctx, query, args...).Scan(&moved); err != nil {
		return false, fmt.Errorf("update run status: %w", err)
	}
	return moved > 0, nil
}

func (q *Queries) currentRunMutableState(ctx context.Context, id string) (state domain.RunStateName, attempt int, generation int64, err error) {
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	err = q.db.QueryRow(ctx, `SELECT state, attempt, ready_generation FROM runs WHERE id = $1`, id).
		Scan(&state, &attempt, &generation)
	if err != nil {
		return "", 0, 0, err
	}
	return state, attempt, generation, nil
}

// runAlreadyMoved reports whether a refused move repeats one that already happened. A claim
// holder only repeats its own move: its generation is current, or its move released the claim,
// which leaves the next generation and the attempt it wrote. A run taken from the holder by a
// pause, a wait or a resume is two generations ahead, or carries another attempt.
func runAlreadyMoved(held int64, current, to domain.RunStateName, wrote FieldWrite[int], attempt int, generation int64) bool {
	if current != to {
		return false
	}
	if held == 0 || generation == held {
		return true
	}
	if !releasesRunClaim(to) || generation != held+1 {
		return false
	}
	written, ok := wrote.Get()
	return !ok || written == attempt
}

// attemptWrite is the attempt a move of one run writes.
func attemptWrite(fields map[string]any) FieldWrite[int] {
	if attempt, ok := fields[fieldAttempt].(int); ok {
		return WriteValue(attempt)
	}
	return FieldWrite[int]{}
}

func (q *Queries) updateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any, within *runTenant) error {
	if err := validateRunStatusFields(fields); err != nil {
		return err
	}
	if err := checkRunStatusFields(from, to, fields); err != nil {
		return err
	}

	moved, err := q.moveRun(ctx, id, from, to, fields, nil, within)
	if err != nil {
		return err
	}
	if moved {
		return nil
	}
	if err := q.requireRunInTenant(ctx, id, within); err != nil {
		return err
	}

	current, attempt, generation, err := q.currentRunMutableState(ctx, id)
	if err != nil {
		return fmt.Errorf("checking current status: %w", err)
	}
	if runAlreadyMoved(RunClaim(ctx, id), current, to, attemptWrite(fields), attempt, generation) {
		return nil
	}
	return fmt.Errorf("%w: id %s from %s", ErrRunConflict, id, from)
}

// UpdateRunStatus moves a run from one state to another. A repeat of a move that already
// happened succeeds; a move from a state the run left returns ErrRunConflict and writes nothing.
func (q *Queries) UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatus")
	defer span.End()

	return q.updateRunStatus(ctx, id, from, to, fields, nil)
}

// UpdateRunStatusReturningOld is UpdateRunStatus that returns the state the run left.
func (q *Queries) UpdateRunStatusReturningOld(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) (domain.RunStateName, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatus")
	defer span.End()

	if err := q.updateRunStatus(ctx, id, from, to, fields, nil); err != nil {
		return "", err
	}
	return from, nil
}

// UpdateRunStatusForActiveRun mirrors UpdateRunStatus but additionally
// constrains the WHERE clause to the supplied attempt. SDK terminal handlers
// route through this so a stale token (run retried, attempt advanced) cannot
// flip a fresh run's status. When zero rows are affected because the attempt
// no longer matches, the call is translated to ErrRunConflict.
func (q *Queries) UpdateRunStatusForActiveRun(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatusForActiveRun")
	defer span.End()

	return q.updateRunStatusForAttempt(ctx, id, from, to, fields, attempt, nil)
}

// UpdateRunStatusForActiveRunScoped is UpdateRunStatusForActiveRun for a run of the project; a run
// outside it is ErrRunNotFound.
func (q *Queries) UpdateRunStatusForActiveRunScoped(ctx context.Context, scope ProjectScope, id string, from, to domain.RunStateName, fields map[string]any, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatusForActiveRunScoped")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update run status: %w", err)
	}
	within, err := bindRunTenant(ctx, scope)
	if err != nil {
		return fmt.Errorf("update run status: %w", err)
	}
	return q.updateRunStatusForAttempt(ctx, id, from, to, fields, attempt, within)
}

func (q *Queries) updateRunStatusForAttempt(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any, attempt int, within *runTenant) error {
	if err := validateRunStatusFields(fields); err != nil {
		return err
	}
	if err := checkRunStatusFields(from, to, fields); err != nil {
		return err
	}

	moved, err := q.moveRun(ctx, id, from, to, fields, &attempt, within)
	if err != nil {
		return err
	}
	if moved {
		return nil
	}

	if err := q.requireRunInTenant(ctx, id, within); err != nil {
		return err
	}

	current, currentAttempt, generation, err := q.currentRunMutableState(ctx, id)
	if err != nil {
		return fmt.Errorf("checking current status: %w", err)
	}
	if currentAttempt != attempt {
		return fmt.Errorf("%w: run %s active attempt %d, requested %d", ErrRunConflict, id, currentAttempt, attempt)
	}
	if runAlreadyMoved(RunClaim(ctx, id), current, to, attemptWrite(fields), currentAttempt, generation) {
		return nil
	}
	return fmt.Errorf("%w: id %s from %s", ErrRunConflict, id, from)
}

// SnoozeRunWithLock moves a run from `from` to `to` without waiting for another writer. When
// another transaction holds the row (reaper, completion, sibling worker), it returns
// ErrRunLocked so callers can no-op instead of dueling for the status update.
//
// The caller observes one of:
//   - nil: the row was locked and moved.
//   - ErrRunLocked: the row is held by another transaction.
//   - ErrRunConflict: the row is no longer in `from`.
//   - ErrRunNotFound: the row does not exist.
func (q *Queries) SnoozeRunWithLock(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SnoozeRunWithLock")
	defer span.End()

	if _, ok := q.db.(TxBeginner); !ok {
		return noTxSupportError("snooze run with lock")
	}

	return q.withTx(ctx, func(txQ *Queries) error {
		var actual domain.RunStateName
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		err := txQ.db.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1 FOR UPDATE NOWAIT`, id).Scan(&actual)
		var pgErr *pgconn.PgError
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrRunNotFound
		case errors.As(err, &pgErr) && pgErr.Code == pgLockNotAvailable:
			return ErrRunLocked
		case err != nil:
			return fmt.Errorf("snooze run with lock: select: %w", err)
		case actual != from:
			return fmt.Errorf("%w: id %s from %s actual %s", ErrRunConflict, id, from, actual)
		}
		return txQ.UpdateRunStatus(ctx, id, from, to, fields)
	})
}

const pgLockNotAvailable = "55P03"

// moveRunsSQL builds a statement that moves every run candidates selects. candidates locks the
// runs in id order and attempt_locks then their open attempts in run id order, before anything
// writes, so writers that hold several runs cannot deadlock (specs/lockorder). result selects from
// moved. candidates ends in FOR UPDATE.
//
// A run it ends is locked with the parent that awaits it, counters first, before the statement
// reads the runs it would lock (runChildEndLocks).
//
// candidates name no claim, so one can commit while the statement waits for a run's lock, of a run
// that was queued or of one that was running and went around. The statement then moves the run that
// claim made running, and the slot and the attempt the claim wrote are not in the snapshot it reads
// them from: runLateClaimEffect frees them.
//
// webhookAttempts is the attempts of the job webhooks of the runs it ends (jobWebhookAttempts), or movesNoJobRun.
//
//nolint:unparam // Every set move is a cancel today; the SET clause stays at the call site, which says what moves.
func moveRunsSQL(webhookAttempts int, candidates, set, result string) string {
	return buildMoveRunsSQL(true, webhookAttempts, candidates, "TRUE", set, result, runLateClaimEffect)
}

// quietMoveRunsSQL is moveRunsSQL for a move between unfinished states, which ends no child and
// has no parent to lock.
func quietMoveRunsSQL(candidates, set, result string) string {
	return buildMoveRunsSQL(false, movesNoJobRun, candidates, "TRUE", set, result, runLateClaimEffect)
}

// buildMoveRunsSQL builds the statement. A statement that endsChildren moves its runs into a
// final state: it takes the locks of runChildEndLocks before it reads its candidates, and records
// the cost and the job webhooks of the runs it ends.
func buildMoveRunsSQL(endsChildren bool, webhookAttempts int, candidates, fence, set, result, late string, before ...string) string {
	effects := RunMoveEffects(RunNoLease)
	if endsChildren {
		effects += ",\n" + runChargeEffect("moved m") + runJobWebhookEffectTimes("moved m", webhookAttempts)
	}
	return buildMoveRunsSQLWith(effects, endsChildren, candidates, fence, set, result, late, before...)
}

// buildMoveRunsSQLWith is buildMoveRunsSQL with the effects that follow moved named by the caller.
// It moves no pipeline run, whatever candidates selects. candidates leaves them out too, so that the
// statement does not lock one after it locked the run of a job.
func buildMoveRunsSQLWith(effects string, endsChildren bool, candidates, fence, set, result, late string, before ...string) string {
	var leading strings.Builder
	for _, cte := range before {
		leading.WriteString(cte + ",\n")
	}
	if endsChildren {
		// The gate is the first condition of the candidates' own WHERE, which Postgres evaluates
		// once, before it reads the rows it would lock, so the counters, the runs and their
		// parents are held first.
		leading.WriteString(runChildEndLocks("SELECT p.id FROM (\n\t"+runCandidatesUnlocked(candidates)+"\n\t) p", "FOR UPDATE") + ",\n")
		candidates = runCandidatesGated(candidates)
	}
	// The count makes Postgres take every attempt lock before it writes the first run.
	return "WITH " + leading.String() + "candidates AS (\n\t" + candidates + "\n),\n" + runAttemptLocks +
		",\nmoved AS (\n\tUPDATE runs r SET " + set +
		"\n\tFROM candidates c\n\tWHERE r.id = c.id AND r.kind <> 'pipeline' AND (SELECT count(*) FROM attempt_locks) >= 0 AND " + fence +
		"\n\tRETURNING old.state AS from_state, r.*\n)" +
		effects + late + "\n" + result
}

// runLateClaimEffect frees what a claim wrote while the statement waited for the run's lock, from a
// fresh snapshot (release_late_claims). It follows the effects of a move and belongs to every move
// that can take a run from a claim its mover does not know (runMoveIsFenced).
//
// The function leaves alone the runs whose slot and attempt the statement freed itself, and those
// are the rows its own writes returned, not the rows its snapshot shows. The snapshot can show the
// slot of an earlier claim that was requeued during the wait: that row is gone, and a run counted
// as seen because of it would keep the slot of the claim that came after.
//
// The row it writes is the one statement of the CTE every run of the statement reaches, whether or
// not there was a claim to free; it is written only for a run that had one. It reads moved, not
// changed: a parent the statement resumes keeps the attempt it suspended open, and no claim took it.
const runLateClaimEffect = `,
late_claims AS (
	INSERT INTO run_events (run_id, type, level, message)
	SELECT l, 'claim_released', 'warn', 'a claim that committed while the run was moved was released'
	FROM release_late_claims(
		(SELECT array_agg(m.id) FROM moved m WHERE m.state <> 'running'),
		(SELECT array_agg(s.run_id) FROM run_slot_release s),
		(SELECT array_agg(a.run_id) FROM run_attempt_close a)) AS l
)`

// runMoveIsFenced reports whether a move can only take the run from the claim its mover knows: it
// names the claim, or the last heartbeat of its attempt. The claim was committed before the mover
// learned of it, so the snapshot of the move shows its slot and its attempt.
func runMoveIsFenced(claim int64, onSilence bool) bool { return claim != 0 || onSilence }

const runAttemptLocks = `attempt_locks AS (
	SELECT a.run_id, a.heartbeat_at FROM run_attempts a
	WHERE a.run_id IN (SELECT id FROM candidates) AND a.outcome IS NULL
	ORDER BY a.run_id
	FOR NO KEY UPDATE
)`

const runCancelSet = `state = 'canceled', failure_reason = NULL, finished_at = $1::timestamptz,
	error = COALESCE(NULLIF($2::text, ''), r.error), next_retry_at = NULL`

// BulkCancelResult holds the per-run outcome of a bulk cancel.
type BulkCancelResult struct {
	ID             string
	PreviousStatus domain.RunStateName
	Canceled       bool
	Error          string
}

// BulkCancelRuns cancels the listed runs that have not finished, and returns them in the order
// of ids.
func (q *Queries) BulkCancelRuns(ctx context.Context, ids []string, finishedAt time.Time, reason string) ([]BulkCancelResult, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BulkCancelRuns")
	defer span.End()
	if len(ids) == 0 {
		return nil, nil
	}
	query := moveRunsSQL(q.jobWebhookAttempts(),
		`SELECT id FROM runs WHERE id = ANY($3::uuid[]) AND kind <> 'pipeline' AND kind <> 'workflow' AND state IN `+runUnfinishedStates+` ORDER BY id FOR UPDATE`,
		runCancelSet,
		`SELECT id, from_state FROM moved`,
	)
	rows, err := q.db.Query(ctx, query, finishedAt, reason, ids)
	if err != nil {
		return nil, fmt.Errorf("bulk cancel runs: %w", err)
	}
	defer rows.Close()
	canceled := make(map[string]domain.RunStateName, len(ids))
	for rows.Next() {
		var id string
		var previousStatus domain.RunStateName
		if err := rows.Scan(&id, &previousStatus); err != nil {
			return nil, fmt.Errorf("scan canceled id: %w", err)
		}
		canceled[id] = previousStatus
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("bulk cancel rows: %w", err)
	}
	results := make([]BulkCancelResult, 0, len(ids))
	for _, id := range ids {
		if previousStatus, ok := canceled[id]; ok {
			results = append(results, BulkCancelResult{
				ID:             id,
				PreviousStatus: previousStatus,
				Canceled:       true,
			})
		}
	}
	return results, nil
}

// BulkCancelFilter defines optional filters for bulk-canceling runs by criteria.
type BulkCancelFilter struct {
	JobID       string
	BatchID     string
	TriggeredBy string
	Status      domain.RunStateName
}

// where is the runs f selects among those of the project that have not started, and
// the placeholder of the project. An environment id takes only runs of that
// environment, whatever the filter names. No pipeline run is among them: its own writer cancels it,
// with its steps.
func (f BulkCancelFilter) where(args *sqlArgs, projectID, environmentID string) (clause, project string) {
	project = args.add(projectID)
	where := []string{
		"project_id = " + project,
		// A workflow run is canceled by its own route, which ends the call that holds it.
		"kind <> 'pipeline'",
		"kind <> 'workflow'",
		"state IN ('scheduled', 'queued')",
		"index_state IN ('scheduled', 'active')",
		"started_at IS NULL",
	}
	if environmentID != "" {
		where = append(where, "environment_id = "+args.add(environmentID)+"::uuid")
	}
	where = append(where, liveProject(project))
	if f.JobID != "" {
		where = append(where, "definition_id = "+args.add(f.JobID))
	}
	if f.BatchID != "" {
		where = append(where, "batch_id = "+args.add(f.BatchID))
	}
	if f.TriggeredBy != "" {
		where = append(where, "triggered_by = "+args.add(f.TriggeredBy))
	}
	if f.Status != "" {
		where = append(where, "state = "+args.add(f.Status), "index_state = "+args.add(runIndexState(f.Status)))
	}
	return strings.Join(where, " AND "), project
}

// BulkCancelLimit is the most runs one BulkCancelByFilterScoped cancels.
const BulkCancelLimit = 10_000

// BulkCancelByFilterScoped cancels the runs of the scope that have not started and match f, at most
// 10000 per call. An environment scope cancels only runs of that environment, whatever the filter
// names.
func (q *Queries) BulkCancelByFilterScoped(ctx context.Context, scope TenantScope, f BulkCancelFilter, now time.Time, reason string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BulkCancelByFilterScoped")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("bulk cancel by filter: %w", err)
	}
	args := sqlArgs{now, reason}
	where, _ := f.where(&args, projectID, environmentID)

	query := moveRunsSQL(q.jobWebhookAttempts(),
		// run-kinds: job, agent, external. BulkCancelFilter.where leaves out pipeline and workflow runs.
		`SELECT id FROM runs WHERE `+where+` ORDER BY id LIMIT `+strconv.Itoa(BulkCancelLimit)+` FOR UPDATE`,
		runCancelSet,
		`SELECT id FROM moved ORDER BY id`,
	)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("bulk cancel by filter: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("bulk cancel by filter scan: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// CanceledRun is a run canceled with the other runs of its job.
type CanceledRun struct {
	ID                string
	JobID             string
	ProjectID         string
	PipelineStepRunID string
	ExecutionMode     domain.ExecutionMode
}

// CancelActiveRunsForJob cancels all unfinished runs of a job.
func (q *Queries) CancelActiveRunsForJob(ctx context.Context, jobID, reason string) ([]CanceledRun, error) {
	return q.cancelActiveRunsForJob(ctx, jobID, nil, reason)
}

// CancelActiveRunsForJobExcept cancels all non-terminal runs for a job except
// excludeRunID. Cron cancel_running uses this after inserting the replacement
// run so the replacement cannot be canceled by the broad active-run update.
func (q *Queries) CancelActiveRunsForJobExcept(ctx context.Context, jobID, excludeRunID, reason string) ([]CanceledRun, error) {
	return q.cancelActiveRunsForJob(ctx, jobID, []string{excludeRunID}, reason)
}

func (q *Queries) cancelActiveRunsForJob(ctx context.Context, jobID string, keepRunIDs []string, reason string) ([]CanceledRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelActiveRunsForJob")
	defer span.End()

	query := moveRunsSQL(q.jobWebhookAttempts(),
		// run-kinds: job. The statement names the job.
		`SELECT id FROM runs WHERE definition_id = $3::uuid AND index_state IN `+runUnfinishedIndexStates+`
		 AND NOT (id = ANY($4::uuid[])) ORDER BY id FOR UPDATE`,
		runCancelSet,
		`SELECT id, definition_id, project_id, COALESCE(pipeline_step_run_id::text, ''), dispatch_mode
		 FROM moved ORDER BY id`,
	)
	if keepRunIDs == nil {
		keepRunIDs = []string{}
	}
	rows, err := q.db.Query(ctx, query, time.Now().UTC(), reason, jobID, keepRunIDs)
	if err != nil {
		return nil, fmt.Errorf("cancel active runs for job: %w", err)
	}
	defer rows.Close()

	var result []CanceledRun
	for rows.Next() {
		var cr CanceledRun
		var execMode string
		if err := rows.Scan(&cr.ID, &cr.JobID, &cr.ProjectID, &cr.PipelineStepRunID, &execMode); err != nil {
			return nil, fmt.Errorf("scan canceled run: %w", err)
		}
		cr.ExecutionMode = domain.ExecutionMode(execMode)
		result = append(result, cr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("cancel active runs rows: %w", err)
	}
	return result, nil
}

// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const pipelineRunMembers = `SELECT r.id FROM runs r
	JOIN pipeline_step_runs wsr ON wsr.job_run_id = r.id
	WHERE wsr.pipeline_run_id = $1::uuid`

// CancelJobRunsByPipelineRun bulk-cancels all non-terminal job runs linked
// to step runs of the given pipeline run.
func (q *Queries) CancelJobRunsByPipelineRun(ctx context.Context, pipelineRunID string, finishedAt time.Time, reason string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelJobRunsByPipelineRun")
	defer span.End()

	return q.cancelJobRunsByPipelineRun(ctx, pipelineRunID, finishedAt, reason, "")
}

// CancelJobRunsByPipelineRunScoped is CancelJobRunsByPipelineRun for a pipeline run of the project,
// and only for the job runs of that project.
func (q *Queries) CancelJobRunsByPipelineRunScoped(ctx context.Context, scope ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelJobRunsByPipelineRunScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("cancel job runs by pipeline run: %w", err)
	}
	return q.cancelJobRunsByPipelineRun(ctx, pipelineRunID, finishedAt, reason, projectID)
}

// ListCanceledStepJobIDsScoped returns the jobs that have a canceled job run among
// those of the steps of the project's pipeline run.
func (q *Queries) ListCanceledStepJobIDsScoped(ctx context.Context, scope ProjectScope, pipelineRunID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCanceledStepJobIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list canceled step jobs: %w", err)
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	rows, err := q.db.Query(ctx, `
		SELECT DISTINCT r.definition_id::text FROM pipeline_step_runs wsr
		JOIN runs r ON r.id = wsr.job_run_id
		WHERE wsr.pipeline_run_id = $1::uuid AND r.project_id = $2::uuid AND r.state = 'canceled'`,
		pipelineRunID, projectID)
	if err != nil {
		return nil, fmt.Errorf("list canceled step jobs: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list canceled step jobs: %w", err)
	}
	return ids, nil
}

// ListStepJobRunIDsScoped lists the job runs that the steps of the project's pipeline runs executed, also
// those that have finished.
func (q *Queries) ListStepJobRunIDsScoped(ctx context.Context, scope ProjectScope, pipelineRunIDs []string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepJobRunIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list step job runs: %w", err)
	}
	// run-kinds: job, workflow, agent, external. The job run of a step.
	rows, err := q.db.Query(ctx, `
		SELECT DISTINCT r.id::text FROM pipeline_step_runs wsr
		JOIN runs r ON r.id = wsr.job_run_id
		WHERE wsr.pipeline_run_id = ANY($1::uuid[]) AND r.project_id = $2::uuid`,
		pipelineRunIDs, projectID)
	if err != nil {
		return nil, fmt.Errorf("list step job runs: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list step job runs: %w", err)
	}
	return ids, nil
}

func (q *Queries) cancelJobRunsByPipelineRun(ctx context.Context, pipelineRunID string, finishedAt time.Time, reason, projectID string) (int64, error) {
	within := ""
	args := []any{finishedAt, reason, pipelineRunID}
	if projectID != "" {
		within = ` AND r.project_id = $4::uuid AND ` + liveProject("$4") + ` AND ` + stepRunOfProject("$3::uuid", "$4")
		args = append(args, projectID)
	}
	query := moveRunsSQL(q.jobWebhookAttempts(),
		// state-ok: the steps of the pipeline run name their runs by id.
		//
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		`SELECT r.id FROM runs r
		 JOIN pipeline_step_runs wsr ON wsr.job_run_id = r.id
		 WHERE wsr.pipeline_run_id = $3::uuid AND r.state IN `+runUnfinishedStates+within+`
		 ORDER BY r.id FOR UPDATE OF r`,
		runCancelSet,
		`SELECT count(*) FROM moved`,
	)
	var count int64
	if err := q.db.QueryRow(ctx, query, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("cancel job runs by pipeline run: %w", err)
	}
	return count, nil
}

// MarkJobRunsPausedByPipelineRun pauses the queued and the running job runs of a pipeline run, also
// one that a claim takes or a retry queues while it waits for the lock. A queued run that waits for a
// retry keeps the time of it. The caller pauses the pipeline run first, in the same transaction, so
// that a writer which asks it (releaseDueRunsSQL, LockPipelineOfRun) queues none of its runs after.
func (q *Queries) MarkJobRunsPausedByPipelineRun(ctx context.Context, pipelineRunID string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MarkJobRunsPausedByPipelineRun")
	defer span.End()

	query := quietMoveRunsSQL(
		// state-ok: the steps of the pipeline run name their runs by id.
		//
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		pipelineRunMembers+` AND r.state IN ('queued', 'running') ORDER BY r.id FOR UPDATE OF r`,
		`state = 'paused', `+runReleaseClaimSet,
		`SELECT count(*) FROM moved`,
	)
	var count int64
	if err := q.db.QueryRow(ctx, query, pipelineRunID).Scan(&count); err != nil {
		return 0, fmt.Errorf("pause job runs by pipeline run: %w", err)
	}
	return count, nil
}

// RequeuePausedJobRuns queues the paused job runs of a pipeline run again.
func (q *Queries) RequeuePausedJobRuns(ctx context.Context, pipelineRunID string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RequeuePausedJobRuns")
	defer span.End()

	runs, err := RequeuePausedRuns(ctx, q.db, pipelineRunID)
	return int64(len(runs)), err
}

// ActivateDueRuns queues at most limit scheduled runs whose time has come, oldest first.
func (q *Queries) ActivateDueRuns(ctx context.Context, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ActivateDueRuns")
	defer span.End()

	if limit <= 0 {
		return 0, nil
	}
	runs, err := ActivateScheduledRuns(ctx, q.db, limit)
	return int64(len(runs)), err
}

// NextRunDelay returns how long until the next delayed run, retry or snooze is due,
// zero or less when one is due now. It reports false when there is none. Each branch
// reads the first entry of the index that ActivateDueRuns and the queue's release read. A run that a
// paused pipeline run holds is due only after the resume, so it is left out.
func (q *Queries) NextRunDelay(ctx context.Context) (time.Duration, bool, error) {
	var seconds *float64
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	if err := q.db.QueryRow(ctx, `
		SELECT extract(epoch FROM min(due) - clock_timestamp())::float8 FROM (
			(SELECT r.scheduled_at AS due FROM runs r WHERE r.state = 'scheduled' AND r.index_state = 'scheduled'
			 AND NOT `+runOfPausedPipeline+` ORDER BY r.scheduled_at LIMIT 1)
			UNION ALL
			(SELECT next_retry_at FROM runs WHERE state = 'queued' AND index_state = 'active' AND next_retry_at IS NOT NULL
			 ORDER BY next_retry_at LIMIT 1)
			UNION ALL
			(SELECT r.next_retry_at FROM runs r WHERE r.state = 'waiting' AND r.index_state = 'waiting' AND r.next_retry_at IS NOT NULL
			 AND NOT `+runOfPausedPipeline+` ORDER BY r.next_retry_at LIMIT 1)
		) next`).Scan(&seconds); err != nil {
		return 0, false, fmt.Errorf("next due run: %w", err)
	}
	if seconds == nil {
		return 0, false, nil
	}
	return time.Duration(*seconds * float64(time.Second)), true, nil
}

// RescheduleRun changes the start time, and optionally the payload, of a run that has not
// started. It returns ErrRunNotFound when there is no such run. The run timeout moves with the start,
// and a spawned child never gets past its parent's. A new payload takes the place of a stored one, whose
// value stays until the run is deleted.
func (q *Queries) RescheduleRun(ctx context.Context, scope TenantScope, runID string, scheduledAt time.Time, payload json.RawMessage) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RescheduleRun")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("reschedule run: %w", err)
	}

	if err := q.requireRunsInScope(ctx, scope, runID); err != nil {
		return fmt.Errorf("reschedule run: %w", err)
	}

	// A pipeline run is never queued, so it has no start time to change.
	//
	// run-kinds: job, workflow, agent, external. The candidates leave out a pipeline run.
	query := `
WITH candidates AS (
	SELECT id, CASE WHEN $2::timestamptz <= now() THEN 'queued' ELSE 'scheduled' END AS target,
		CASE WHEN triggered_by = '` + string(domain.TriggerSpawn) + `'
			THEN (SELECT p.deadline_at FROM runs p WHERE p.id = runs.parent_run_id) END AS parent_deadline
	FROM runs
	WHERE id = $1::uuid AND kind <> 'pipeline' AND state IN ('scheduled', 'queued') AND started_at IS NULL
	FOR UPDATE
),
moved AS (
	UPDATE runs r SET
		state = c.target,
		scheduled_at = $2::timestamptz,
		expires_at = ` + runWindowFrom("GREATEST($2::timestamptz, now())") + `,
		deadline_at = CASE WHEN r.deadline_at = c.parent_deadline THEN r.deadline_at
			ELSE LEAST(GREATEST($2::timestamptz, now()) + (r.deadline_at - GREATEST(r.scheduled_at, r.created_at)), c.parent_deadline) END,
		payload = COALESCE($3::jsonb, r.payload),
		payload_ref = CASE WHEN $3::jsonb IS NULL THEN r.payload_ref END,
		ready_generation = r.ready_generation + (c.target = 'queued' AND r.state <> 'queued')::int,
		queued_at = CASE WHEN c.target = 'queued' AND r.state <> 'queued' THEN now() ELSE r.queued_at END
	FROM candidates c
	WHERE r.id = c.id
	RETURNING old.state AS from_state, r.*
)` + RunMoveEffects(RunNoLease) + "," + runTimerEffect() + `
SELECT count(*) FROM moved`

	var moved int
	if err := q.db.QueryRow(ctx, query, runID, scheduledAt, dbscan.NilIfEmptyRawMessage(payload)).Scan(&moved); err != nil {
		return fmt.Errorf("reschedule run: %w", err)
	}
	if moved == 0 {
		return ErrRunNotFound
	}
	return nil
}

// A heartbeat writes heartbeat_at and nothing else. The lease is measured from it and no index
// covers it, so the update can be HOT and no other table is written. $2 holds, for each run of
// $1, the claim the caller has on it, or 0. The attempts are locked in run id order, the order
// every writer of several takes them in (specs/lockorder).
//
// A workflow call's lease is also renewed by its journal saves, which write heartbeat_at once a
// third of the lease has passed (workflowSaveSQL). A beat of an attempt renewed less than a third
// of its lease ago neither locks nor writes it (leaseNotRenewedSQL): the lease has at least two
// thirds left, the next beat comes within a third (STALE_THRESHOLD is at least three heartbeat
// intervals), and the lease sweep reads the same heartbeat_at. A job attempt is always beaten, by
// the same plan as before the condition. Every run kind beats here: a claim, a run token or the job
// run of a step names the run, and the kind is compared only for the lease a save renewed.
const runHeartbeatSQL = `
WITH beating AS MATERIALIZED (
	SELECT a.id
	FROM unnest($1::uuid[], $2::bigint[]) AS held(run_id, generation)
	JOIN runs r ON r.id = held.run_id
	JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
	WHERE a.outcome IS NULL AND (held.generation = 0 OR a.claim_generation = held.generation)
	  AND ` + leaseNotRenewedSQL + `
	ORDER BY a.run_id
	FOR NO KEY UPDATE OF a
)
UPDATE run_attempts a SET heartbeat_at = now() FROM beating b WHERE a.id = b.id`

// runHeartbeatOneSQL is runHeartbeatSQL for one run. Its update locks the one open attempt it
// writes and waits for no other row, so it cannot be part of a cycle of waits and needs no
// ordered lock of its own. That lock is a write-ahead log record of its own (specs/lockorder). It
// beats every run kind, as runHeartbeatSQL does.
const runHeartbeatOneSQL = `
UPDATE run_attempts a SET heartbeat_at = now()
FROM runs r
WHERE r.id = $1::uuid AND a.run_id = r.id AND a.attempt_number = r.attempt
  AND a.outcome IS NULL AND ($2::bigint = 0 OR a.claim_generation = $2::bigint)
  AND ` + leaseNotRenewedSQL

// leaseNotRenewedSQL leaves out the open attempt a of the run r when it is a workflow call whose
// lease was renewed less than a third of it ago. An attempt without a lease is never left out.
const leaseNotRenewedSQL = `NOT COALESCE(r.kind = 'workflow' AND a.heartbeat_at >= now() - a.lease_duration / 3, false)`

// runHeldSQL says the open attempt of a run is still the one of a claim. A beat that wrote nothing
// asks it, to tell a lease a journal save renewed from a claim the run left.
//
// run-kinds: job, workflow, agent, external. A claim or a run token names it.
const runHeldSQL = `
SELECT EXISTS (
	SELECT 1 FROM runs r JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
	WHERE r.id = $1::uuid AND a.outcome IS NULL AND a.claim_generation = $2::bigint
)`

// commitsAsync ends the WHERE clause of a statement so that its transaction commits without
// waiting for its WAL to reach disk. A database crash can lose what such a statement wrote in its
// last moments, so each statement that uses it says why that is safe. The setting is local to the
// statement's own transaction, so the statement must never run inside a caller's transaction,
// where it would make that transaction's other writes asynchronous too (commitsOnItsOwn).
//
// A heartbeat uses it: a lease is tens of seconds long, the next beat refreshes it, and the reaper
// acts only on a beat that is older than the lease. So does the record of a call (RecordCallSent).
const commitsAsync = `
  AND (SELECT set_config('synchronous_commit', 'off', true)) = 'off'`

const (
	runHeartbeatAsyncSQL    = runHeartbeatSQL + commitsAsync
	runHeartbeatOneAsyncSQL = runHeartbeatOneSQL + commitsAsync
)

// beatRuns heartbeats the open attempts of ids and returns how many it wrote. An attempt whose
// lease a journal save renewed a moment ago is found and not written.
func (q *Queries) beatRuns(ctx context.Context, ids []string, claims []int64) (int64, error) {
	async := q.commitsOnItsOwn(ctx)
	var (
		tag pgconn.CommandTag
		err error
	)
	switch {
	case len(ids) == 1 && async:
		tag, err = q.db.Exec(ctx, runHeartbeatOneAsyncSQL, ids[0], claims[0])
	case len(ids) == 1:
		tag, err = q.db.Exec(ctx, runHeartbeatOneSQL, ids[0], claims[0])
	case async:
		tag, err = q.db.Exec(ctx, runHeartbeatAsyncSQL, ids, claims)
	default:
		tag, err = q.db.Exec(ctx, runHeartbeatSQL, ids, claims)
	}
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// commitsOnItsOwn reports whether a statement run on q commits a transaction of its own, so that
// a setting made local to it reaches nothing else. A statement inside a caller's transaction, a
// savepoint, or a read scope does not.
func (q *Queries) commitsOnItsOwn(ctx context.Context) bool {
	if _, ok := TxFromContext(ctx); ok {
		return false
	}
	if _, ok := readScopeFromContext(ctx); ok {
		return false
	}
	_, inTx := q.db.(pgx.Tx)
	return !inTx
}

// UpdateHeartbeat records that the holder of a run is alive. It returns ErrRunNotFound for a run
// that does not exist, and ErrRunConflict when the caller holds a claim the run has left.
func (q *Queries) UpdateHeartbeat(ctx context.Context, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateHeartbeat")
	defer span.End()

	claim, held := runClaimGeneration(ctx, id)
	beaten, err := q.beatRuns(ctx, []string{id}, []int64{claim})
	if err != nil {
		return fmt.Errorf("update heartbeat: %w", err)
	}
	if beaten > 0 {
		return nil
	}
	if held {
		var renewed bool
		if err := q.db.QueryRow(ctx, runHeldSQL, id, claim).Scan(&renewed); err != nil {
			return fmt.Errorf("update heartbeat: %w", err)
		}
		if renewed {
			return nil
		}
		return fmt.Errorf("%w: run %s left claim %d", ErrRunConflict, id, claim)
	}
	var exists bool
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1)`, id).Scan(&exists); err != nil {
		return fmt.Errorf("update heartbeat: %w", err)
	}
	if !exists {
		return fmt.Errorf("%w: %s", ErrRunNotFound, id)
	}
	return nil
}

// UpdateHeartbeatForActiveRun is UpdateHeartbeat for the holder of one attempt of a running or
// waiting run.
func (q *Queries) UpdateHeartbeatForActiveRun(ctx context.Context, scope ProjectScope, id string, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateHeartbeatForActiveRun")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update active run heartbeat: %w", err)
	}
	if err := q.EnsureRunActiveForAttempt(ctx, scope, id, attempt); err != nil {
		return err
	}
	// Zero beats whichever claim is open. A caller that holds one beats only its
	// own, so a late holder cannot keep its successor looking alive.
	claim, _ := runClaimGeneration(ctx, id)
	beaten, err := q.beatRuns(ctx, []string{id}, []int64{claim})
	if err != nil {
		return fmt.Errorf("update active run heartbeat: %w", err)
	}
	if beaten > 0 {
		return nil
	}
	// A waiting holder has no open attempt to beat. Anyone else who beat nothing
	// lost the run after the check above and must be told.
	return q.EnsureRunActiveForAttempt(ctx, scope, id, attempt)
}

// BatchUpdateHeartbeat records a heartbeat for each of the runs. A run whose claim in ctx has
// been superseded is skipped, so a stalled holder cannot keep its successor looking alive.
func (q *Queries) BatchUpdateHeartbeat(ctx context.Context, ids []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BatchUpdateHeartbeat")
	defer span.End()

	if len(ids) == 0 {
		return nil
	}
	claims := lo.Map(ids, func(id string, _ int) int64 {
		generation, _ := runClaimGeneration(ctx, id)
		return generation
	})
	if _, err := q.beatRuns(ctx, ids, claims); err != nil {
		return fmt.Errorf("batch update heartbeat: %w", err)
	}
	return nil
}

// UpdateRunMetadata merges annotations into the run's metadata.
func (q *Queries) UpdateRunMetadata(ctx context.Context, id string, annotations map[string]string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunMetadata")
	defer span.End()

	encoded, err := json.Marshal(annotations)
	if err != nil {
		return fmt.Errorf("marshal annotations: %w", err)
	}

	tag, err := q.db.Exec(ctx, `UPDATE runs SET metadata = metadata || $1::jsonb WHERE id = $2 AND kind <> 'pipeline'`, encoded, id)
	if err != nil {
		return fmt.Errorf("update run metadata: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrRunNotFound, id)
	}
	return nil
}

// UpdateRunMetadataForActiveRun is UpdateRunMetadata for the holder of one attempt of a running
// or waiting run.
func (q *Queries) UpdateRunMetadataForActiveRun(ctx context.Context, scope ProjectScope, id string, annotations map[string]string, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunMetadataForActiveRun")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update active run metadata: %w", err)
	}

	encoded, err := json.Marshal(annotations)
	if err != nil {
		return fmt.Errorf("marshal annotations: %w", err)
	}

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	tag, err := q.db.Exec(ctx, `
		UPDATE runs SET metadata = metadata || $1::jsonb
		WHERE id = $2 AND attempt = $3 AND state IN ('running', 'waiting') AND `+runHeldClaim("runs", 4)+` AND `+runOfProject("runs", 5),
		encoded, id, attempt, runClaimParam(ctx, id), projectID)
	if err != nil {
		return fmt.Errorf("update active run metadata: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return q.refusedRunTokenWrite(ctx, scope, id, attempt)
	}
	return nil
}

// UpdateRunDebugMode turns debug capture on or off for a run.
func (q *Queries) UpdateRunDebugMode(ctx context.Context, scope TenantScope, runID string, debugMode bool) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunDebugMode")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update run debug mode: %w", err)
	}

	if err := q.requireRunsInScope(ctx, scope, runID); err != nil {
		return fmt.Errorf("update run debug mode: %w", err)
	}

	tag, err := q.db.Exec(ctx, `UPDATE runs SET debug_mode = $1,
		debug_since = CASE WHEN $1 AND NOT debug_mode THEN now() ELSE debug_since END
		WHERE id = $2 AND kind <> 'pipeline'`, debugMode, runID)
	if err != nil {
		return fmt.Errorf("update run debug mode: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrRunNotFound, runID)
	}
	return nil
}

// ResetRunIdempotencyKey frees the key of a run that is not running or waiting.
func (q *Queries) ResetRunIdempotencyKey(ctx context.Context, scope TenantScope, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResetRunIdempotencyKey")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("reset idempotency key: %w", err)
	}

	if _, ok := q.db.(TxBeginner); !ok {
		return fmt.Errorf("reset idempotency key requires transaction support: %w", ErrTransactionUnsupported)
	}
	if err := q.requireRunsInScope(ctx, scope, runID); err != nil {
		return fmt.Errorf("reset idempotency key: %w", err)
	}

	return q.withTx(ctx, func(txQ *Queries) error {
		var idempotencyKey *string
		var jobID, projectID string
		err := txQ.db.QueryRow(ctx, `
			SELECT idempotency_key, definition_id, project_id
			FROM runs
			WHERE id = $1 AND kind <> 'pipeline' AND state NOT IN ('running', 'waiting')
			FOR UPDATE`,
			runID,
		).Scan(&idempotencyKey, &jobID, &projectID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrRunNotFound
			}
			return fmt.Errorf("reset idempotency key fetch: %w", err)
		}

		if idempotencyKey == nil || *idempotencyKey == "" {
			return nil
		}

		// run-kinds: job, workflow, agent, external. The statement above locked the run and leaves out a pipeline run.
		if _, err := txQ.db.Exec(ctx, `UPDATE runs SET idempotency_key = NULL WHERE id = $1`, runID); err != nil {
			return fmt.Errorf("reset idempotency key update: %w", err)
		}

		_, err = txQ.db.Exec(ctx, `
			DELETE FROM trigger_keys
			WHERE project_id = $1 AND scope_kind = 'job' AND scope_id = $2 AND key = $3 AND run_id = $4`,
			projectID, jobID, *idempotencyKey, runID,
		)
		if err != nil {
			return fmt.Errorf("reset idempotency key cleanup: %w", err)
		}

		return nil
	})
}
