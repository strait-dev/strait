package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The waits of code-first workflow runs (specs/workflowwait). A call opens them with a save of its own, which is
// never part of a group of plain saves: it takes the lock of each event key first, then the run, then its attempt,
// then writes the waits and the journal rows (specs/workflowwaitlocks). A wait that is already met when it opens is
// saved with its result, and the run does not sleep.

// The timer kinds of workflow waits. The timer driver fires them through the owner in internal/workflows.
const (
	// TimerWorkflowWait ends a sleep, or times out an event wait. The subject is the wait.
	TimerWorkflowWait TimerKind = "workflow_wait"
	// TimerWorkflowEvent gives an event to the open workflow waits on its key, a block at a time. The subject is
	// the event, then the event and the last wait a block looked at. It is written with the event, so it is the
	// mark that the waits of the event were not looked at yet.
	TimerWorkflowEvent TimerKind = "workflow_event"
	// TimerWorkflowInvoke starts the child run of an invoke. The subject is the wait.
	TimerWorkflowInvoke TimerKind = "workflow_invoke"
	// TimerWorkflowChild tells the parent of a child run that ended. The subject is the child run.
	TimerWorkflowChild TimerKind = "workflow_child"
	// TimerWorkflowCancelChildren cancels the children of the invokes a workflow run stopped waiting for: those of
	// a run that ended, and of the losers of a select. The subject is the run. It runs in a transaction that locks
	// no parent, since no transaction locks a parent and its child.
	TimerWorkflowCancelChildren TimerKind = "workflow_cancel_children"
)

// The kinds and states of a workflow wait.
const (
	WorkflowWaitSleep  = "sleep"
	WorkflowWaitEvent  = "event"
	WorkflowWaitInvoke = "invoke"

	WorkflowWaitOpen     = "open"
	WorkflowWaitResolved = "resolved"
	WorkflowWaitExpired  = "expired"
	WorkflowWaitCanceled = "canceled"
)

// WorkflowWaitOpening is one save of a call that opens waits. Its steps are saved together or not at all.
type WorkflowWaitOpening struct {
	RunID, ProjectID string
	// EnvironmentID is the environment the caller is bound to, or empty for every environment of the project.
	EnvironmentID string
	// Attempt is the attempt of the call, or 0 for the one open attempt of the claim, as a worker's save names
	// none. The claim fences the save either way: an attempt is open under one claim at a time.
	Attempt                int
	Claim                  int64
	WorkerID, AssignmentID string
	// Met is the number of journal rows the code met before its first save, or -1 in a later save.
	Met      int
	MaxSteps int
	Steps    []WorkflowWaitStep
	// CheckInput, when set, checks the input of an invoke of a workflow, inline or the RefInput of its reference,
	// against the input schema of the version the opening pins the child to, in the transaction of the opening, so the check and the pin see the
	// same version. A refusal refuses the whole save with an *InvokeInputRefusedError, and nothing is saved.
	CheckInput func(versionID string, schema, input json.RawMessage) error
}

// InvokeInputRefusedError is the refusal of an opening whose invoke of a workflow has an input that the input
// schema of the child's version does not accept. Field names the input in the save.
type InvokeInputRefusedError struct {
	Field string
	Err   error
}

func (e *InvokeInputRefusedError) Error() string { return e.Field + ": " + e.Err.Error() }

func (e *InvokeInputRefusedError) Unwrap() error { return e.Err }

// WorkflowWaitStep is one step that waits: one wait, or one for each branch of a select.
type WorkflowWaitStep struct {
	Key     uuid.UUID
	Branch  string
	Name    string
	Counter int
	Type    string
	Waits   []WorkflowWaitSpec
}

// WorkflowWaitSpec is what one wait waits for.
type WorkflowWaitSpec struct {
	// Label names the branch of a select, and is empty for a wait of its own.
	Label string
	Kind  string
	// Sleep is the length of a sleep. Until, when set, is the end of a sleep_until instead. TooLong is a sleep
	// past the longest one, saved failed with strait.wait_too_long.
	Sleep   time.Duration
	TooLong bool
	Until   *time.Time
	// EventKey, Filter and Timeout are those of an event wait. A Timeout of 0 waits for ever.
	EventKey string
	Filter   json.RawMessage
	Timeout  time.Duration
	// Invoke is the child an invoke starts.
	Invoke *WorkflowInvokeTarget
}

// WorkflowInvokeTarget is what an invoke starts.
type WorkflowInvokeTarget struct {
	Kind    string          `json:"kind"`
	Slug    string          `json:"slug"`
	Version string          `json:"version,omitempty"`
	Input   json.RawMessage `json:"input,omitempty"`
	// InputRef is an input over the inline limit that the parent uploaded, in place of Input. The opening makes the
	// parent its owner, and the start of the child makes the child an owner too (specs/bigvalue, InvokeInput).
	InputRef *domain.ValueRef `json:"input_ref,omitempty"`
	// TimeoutMs bounds the child: its deadline is the earlier of this and the parent's.
	TimeoutMs int64 `json:"timeout_ms,omitempty"`
	// DefinitionID is the job, pipeline or workflow the open found, and VersionID its version when one is named.
	DefinitionID string `json:"definition_id,omitempty"`
	VersionID    string `json:"version_id,omitempty"`
	// InputField names the input in the save, for a refusal of it.
	InputField string `json:"-"`
	// RefInput is the value InputRef names, read and checked against its size and hash before the opening's
	// transaction, so the input schema of the child's version can be checked in it without object storage. Nil when
	// the caller read nothing, and then a referenced input is not checked.
	RefInput json.RawMessage `json:"-"`
	// movesSecrets is set at the opening when the version of a job must not run: see jobVersionMovesSecrets.
	movesSecrets bool
	// inputSchema is the input schema of the workflow version the open found.
	inputSchema json.RawMessage
}

// The kinds an invoke may start.
const (
	InvokeJob      = "job"
	InvokePipeline = "pipeline"
	InvokeWorkflow = "workflow"
)

// The error types Strait saves on a step that waits.
const (
	ErrorTypeTargetNotFound = "strait.target_not_found"
	ErrorTypeDepthExceeded  = "strait.depth_exceeded"
	ErrorTypeChildFailed    = "strait.child_failed"
	ErrorTypeBranchCanceled = "strait.branch_canceled"
	ErrorTypeWaitTooLong    = "strait.wait_too_long"
)

// MaxWorkflowInvokeDepth is how deep invokes may nest (protocol 1.0).
const MaxWorkflowInvokeDepth = 10

// WaitFilter reports whether an event payload fits the filter of a wait. A filter that cannot be evaluated fits
// nothing.
type WaitFilter func(filter, payload json.RawMessage) bool

// workflowWaitRun is the run of an opening, read under its lock.
type workflowWaitRun struct {
	state      domain.RunStateName
	generation int64
	attempt    int
	// attemptOpen is the number of the open attempt the claim holds, as locked.
	attemptOpen   int
	createdAt     time.Time
	depth         int
	environmentID *string
	deadline      *time.Time
	now           time.Time
	pause         bool
	waitsResolved int
}

const workflowWaitRunLockSQL = `
SELECT r.state, r.ready_generation, r.attempt, r.created_at, r.lineage_depth, r.environment_id::text, r.deadline_at, now()
FROM runs r
WHERE r.id = $1::uuid AND r.project_id = $2::uuid AND r.kind = 'workflow'
FOR NO KEY UPDATE`

const workflowWaitAttemptLockSQL = `
SELECT a.pause_requested, a.waits_resolved, a.attempt_number FROM run_attempts a
WHERE a.run_id = $1::uuid AND ($2::int = 0 OR a.attempt_number = $2::int) AND a.project_id = $3::uuid AND a.claim_generation = $4
  AND a.outcome IS NULL
  AND ($5 = '' OR a.environment_id = NULLIF($5, '')::uuid)
  AND ($7 = '' OR EXISTS (
	SELECT 1 FROM worker_tasks t
	WHERE t.id = NULLIF($7, '')::uuid AND t.run_id = a.run_id AND t.project_id = a.project_id AND t.worker_id = $6))
FOR NO KEY UPDATE`

// OpenWorkflowWaits opens the waits of one save in one transaction and answers it as SaveWorkflowSteps does. A
// step already in the journal is answered with its row, so a save sent again opens nothing twice. fits evaluates
// the filter of an event wait.
func (q *Queries) OpenWorkflowWaits(ctx context.Context, open WorkflowWaitOpening, fits WaitFilter) (WorkflowSaveAnswer, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OpenWorkflowWaits")
	defer span.End()

	scope, err := NewProjectScope(open.ProjectID)
	if err != nil {
		return WorkflowSaveAnswer{}, err
	}
	bound, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowSaveAnswer{}, fmt.Errorf("open workflow waits: %w", err)
	}
	var answer WorkflowSaveAnswer
	err = bound.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		var err error
		answer, err = tx.openWorkflowWaits(ctx, projectID, open, fits)
		return err
	})
	if err != nil {
		return WorkflowSaveAnswer{}, fmt.Errorf("open workflow waits: %w", err)
	}
	return answer, nil
}

// An opening costs five round trips (design.md section 5): the begin; the event keys, the run and its attempt
// locked in one batch, in that order (specs/workflowwaitlocks, rules 1 to 3); the rows saved already, the count of
// the journal, the branches lost and the first events of each key read in one batch, each statement after the
// locks, so each sees what committed while they were awaited; the journal rows, the waits with their timers and
// the lease written in one statement; and the commit. An invoke reads its target too, and a wait that reads past
// the first events of its key reads on.
func (q *Queries) openWorkflowWaits(ctx context.Context, projectID string, open WorkflowWaitOpening, fits WaitFilter) (WorkflowSaveAnswer, error) {
	run, verdict, err := q.lockWorkflowWaitRun(ctx, projectID, open)
	if err != nil || verdict != WorkflowSaved {
		return WorkflowSaveAnswer{Verdict: verdict}, err
	}
	// The reads and writes below name the attempt; a save on a stream names none until the lock found it.
	open.Attempt = run.attempt
	answer := WorkflowSaveAnswer{Verdict: WorkflowSaved, Pause: run.pause, WaitsResolved: run.waitsResolved}
	read, err := q.getWorkflowOpening(ctx, projectID, run, open)
	if err != nil {
		return WorkflowSaveAnswer{}, err
	}
	if verdict := judgeWorkflowOpening(open, read); verdict != WorkflowSaved {
		return WorkflowSaveAnswer{Verdict: verdict}, nil
	}
	plan := workflowOpenPlan{
		run: run, open: open, projectID: projectID, fits: fits, taken: map[string]bool{}, lost: read.lost,
		firstEvents: read.events,
	}
	if answer.Steps, err = plan.decideAll(ctx, q, read.saved); err != nil {
		return WorkflowSaveAnswer{}, err
	}
	if len(plan.journal) == 0 {
		return answer, nil
	}
	if taken, err := plan.takeInvokeInputs(ctx, q); err != nil || !taken {
		return WorkflowSaveAnswer{Verdict: WorkflowValueMissing}, err
	}
	if err := q.writeWorkflowOpening(ctx, &plan); err != nil {
		return WorkflowSaveAnswer{}, err
	}
	return answer, nil
}

func eventKeysOf(steps []WorkflowWaitStep) []string {
	var keys []string
	for i := range steps {
		for _, wait := range steps[i].Waits {
			if wait.Kind == WorkflowWaitEvent {
				keys = append(keys, wait.EventKey)
			}
		}
	}
	return keys
}

// holdWorkflowEventKeys queues the statement that takes the lock of each event key shared, all of them before the
// run, in the order of the numbers the locks use, each once (specs/workflowwaitlocks, rules 2 and 3), and returns
// how many statements it queued. The delivery of an event takes its key alone before it reads the open waits, so
// an opening either sees the event or is seen by its delivery. The events are read by a later statement, which
// sees what was committed while the lock was awaited.
func (q *Queries) holdWorkflowEventKeys(batch *pgx.Batch, projectID string, keys []string) int {
	if len(keys) == 0 {
		return 0
	}
	batch.Queue(`SELECT pg_advisory_xact_lock_shared(k.lock) FROM (
		SELECT DISTINCT `+eventKeyLock("$1::uuid", "key")+` AS lock FROM unnest($2::text[]) AS key ORDER BY 1) k`,
		projectID, keys)
	return 1
}

// lockWorkflowWaitRun takes the event keys, locks the run and then its open attempt, in one batch, and checks the
// claim as a save does. Each statement of the batch runs after the one before it, so the order of the locks is
// that of the statements. The attempt is locked also when the run turns out ended or claimed again: the verdict
// then writes nothing, and the transaction ends at once.
func (q *Queries) lockWorkflowWaitRun(ctx context.Context, projectID string, open WorkflowWaitOpening) (workflowWaitRun, WorkflowSaveVerdict, error) {
	batch := &pgx.Batch{}
	held := q.holdWorkflowEventKeys(batch, projectID, eventKeysOf(open.Steps))
	batch.Queue(workflowWaitRunLockSQL, open.RunID, projectID)
	batch.Queue(workflowWaitAttemptLockSQL, open.RunID, open.Attempt, projectID, open.Claim, open.EnvironmentID,
		open.WorkerID, open.AssignmentID)
	var (
		run                    workflowWaitRun
		state                  string
		attempt, depth, waits  int32
		attemptOpen            int32
		runFound, attemptFound bool
	)
	err := q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		if err := drain(results, held); err != nil {
			return fmt.Errorf("hold event keys: %w", err)
		}
		err := results.QueryRow().Scan(&state, &run.generation, &attempt, &run.createdAt, &depth, &run.environmentID,
			&run.deadline, &run.now)
		if runFound = !errors.Is(err, pgx.ErrNoRows); runFound && err != nil {
			return fmt.Errorf("lock run: %w", err)
		}
		err = results.QueryRow().Scan(&run.pause, &waits, &attemptOpen)
		if attemptFound = !errors.Is(err, pgx.ErrNoRows); attemptFound && err != nil {
			return fmt.Errorf("lock attempt: %w", err)
		}
		return nil
	})
	if err != nil {
		return workflowWaitRun{}, "", err
	}
	run.state, run.attempt, run.depth, run.waitsResolved = domain.RunStateName(state), int(attempt), int(depth), int(waits)
	run.attemptOpen = int(attemptOpen)
	if verdict := judgeWorkflowWaitRun(&run, open, runFound, attemptFound); verdict != WorkflowSaved {
		return workflowWaitRun{}, verdict, nil
	}
	return run, WorkflowSaved, nil
}

// judgeWorkflowWaitRun checks the claim of an opening on its run and attempt, as read under their locks. An
// opening that names no attempt, as a worker's save on its stream does, takes the open attempt of its claim, which
// must be the attempt of the run.
func judgeWorkflowWaitRun(run *workflowWaitRun, open WorkflowWaitOpening, runFound, attemptFound bool) WorkflowSaveVerdict {
	switch {
	case !runFound || run.state.IsFinal():
		return WorkflowRunEnded
	case run.state != domain.RunStateRunning || run.generation != open.Claim || !attemptFound ||
		run.attemptOpen != run.attempt || (open.Attempt != 0 && open.Attempt != run.attempt):
		return WorkflowClaimLost
	default:
		return WorkflowSaved
	}
}

// workflowOpeningRead is what an opening reads after its locks.
type workflowOpeningRead struct {
	// saved are the rows of the steps in the journal already.
	saved map[uuid.UUID]WorkflowSavedStep
	// others counts the rows other claims first saved, and total the rows, up to one past the limit.
	others, total int64
	// lost are the branch paths of the opening whose group was decided against them.
	lost map[string]bool
	// events is the first page of the events of each key the opening waits on.
	events map[string][]workflowEventCandidate
}

const workflowRowsOfSQL = `
SELECT step_key, state, attempt, COALESCE(decided_by, ''), timed_out, COALESCE(child_run_id::text, ''),
	error::text, result_ref::text, result::text
FROM workflow_run_steps WHERE run_id = $1::uuid AND step_key = ANY($2::uuid[])`

// workflowOpeningCountSQL counts the rows other claims first saved, so the next try of a row that this claim saved
// after the opening does not make the opening, sent again, a change of code (specs/workflowall-tools, MetFix).
const workflowOpeningCountSQL = `
SELECT count(*) FILTER (WHERE COALESCE(first_claim, saved_claim) <> $2), count(*)
FROM (SELECT first_claim, saved_claim FROM workflow_run_steps WHERE run_id = $1::uuid LIMIT $3) s`

// getWorkflowOpening reads, in one batch after the locks, the rows of the steps in the journal already, the count
// of the journal, the branches of the opening that lost their group, and the first events of each key it waits
// on. The branches of steps saved already are read too, and not used.
func (q *Queries) getWorkflowOpening(ctx context.Context, projectID string, run workflowWaitRun, open WorkflowWaitOpening) (workflowOpeningRead, error) {
	keys, paths, eventKeys := workflowOpeningAsks(open.Steps)
	batch := &pgx.Batch{}
	batch.Queue(workflowRowsOfSQL, open.RunID, keys)
	batch.Queue(workflowOpeningCountSQL, open.RunID, open.Claim, open.MaxSteps+1)
	if len(paths) > 0 {
		batch.Queue(workflowBranchesLostSQL, open.RunID, paths)
	}
	for _, key := range eventKeys {
		batch.Queue(workflowEventCandidatesSQL, projectID, key, run.createdAt, run.environmentID, open.RunID,
			time.Time{}, uuid.Nil.String(), workflowEventPage)
	}
	read := workflowOpeningRead{lost: make(map[string]bool, len(paths)), events: make(map[string][]workflowEventCandidate, len(eventKeys))}
	err := q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		return read.scan(results, len(open.Steps), len(paths) > 0, eventKeys)
	})
	if err != nil {
		return workflowOpeningRead{}, err
	}
	return read, nil
}

// workflowOpeningAsks returns what the read of an opening asks for: the keys of its steps, their branch paths
// without the empty one, and the event keys they wait on, sorted, each once.
func workflowOpeningAsks(steps []WorkflowWaitStep) (keys []uuid.UUID, paths, eventKeys []string) {
	keys = make([]uuid.UUID, len(steps))
	for i := range steps {
		keys[i] = steps[i].Key
		if path := steps[i].Branch; path != "" && !slices.Contains(paths, path) {
			paths = append(paths, path)
		}
	}
	eventKeys = eventKeysOf(steps)
	slices.Sort(eventKeys)
	return keys, paths, slices.Compact(eventKeys)
}

// scan reads the answers of the batch of getWorkflowOpening, in the order it queued them.
func (r *workflowOpeningRead) scan(results pgx.BatchResults, steps int, branches bool, eventKeys []string) error {
	var err error
	if r.saved, err = scanWorkflowRowsOf(results, steps); err != nil {
		return err
	}
	if err := results.QueryRow().Scan(&r.others, &r.total); err != nil {
		return fmt.Errorf("count saved steps: %w", err)
	}
	if branches {
		if err := scanWorkflowBranchesLost(results, r.lost); err != nil {
			return err
		}
	}
	for _, key := range eventKeys {
		rows, err := results.Query()
		if err != nil {
			return fmt.Errorf("read events of a wait: %w", err)
		}
		if r.events[key], err = collectWorkflowEventCandidates(rows); err != nil {
			return err
		}
	}
	return nil
}

func scanWorkflowRowsOf(results pgx.BatchResults, n int) (map[uuid.UUID]WorkflowSavedStep, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, fmt.Errorf("read saved steps: %w", err)
	}
	defer rows.Close()
	saved := make(map[uuid.UUID]WorkflowSavedStep, n)
	for rows.Next() {
		var (
			key                            uuid.UUID
			row                            WorkflowSavedStep
			attempt                        int32
			errorText, refText, resultText *string
		)
		if err := rows.Scan(&key, &row.State, &attempt, &row.DecidedBy, &row.TimedOut, &row.ChildRunID, &errorText,
			&refText, &resultText); err != nil {
			return nil, fmt.Errorf("read saved steps: %w", err)
		}
		row.Attempt = int(attempt)
		row.Error, row.ResultRef, row.Result = rawOf(errorText), rawOf(refText), rawOf(resultText)
		saved[key] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read saved steps: %w", err)
	}
	return saved, nil
}

// judgeWorkflowOpening checks met and the size of the journal as a save of plain steps does, on the count read
// after the run and the attempt are locked, whose snapshot holds what committed while the locks were awaited.
func judgeWorkflowOpening(open WorkflowWaitOpening, read workflowOpeningRead) WorkflowSaveVerdict {
	if open.Met >= 0 && int64(open.Met) != read.others {
		return WorkflowCodeChanged
	}
	fresh := len(open.Steps) - len(read.saved)
	if fresh > 0 && int(read.total)+fresh > open.MaxSteps {
		return WorkflowTooManySteps
	}
	return WorkflowSaved
}

// workflowOpenPlan collects the rows an opening writes.
type workflowOpenPlan struct {
	run       workflowWaitRun
	open      WorkflowWaitOpening
	projectID string
	fits      WaitFilter
	// taken are the events this opening gave to a wait already.
	taken map[string]bool
	// lost are the branch paths of the opening whose group was decided against them.
	lost map[string]bool
	// firstEvents are the first events of each key, read with the journal.
	firstEvents map[string][]workflowEventCandidate
	journal     []workflowJournalInsert
	waits       []workflowWaitInsert
}

type workflowJournalInsert struct {
	step      *WorkflowWaitStep
	state     string
	result    json.RawMessage
	errorJSON json.RawMessage
	child     string
	decidedBy string
}

type workflowWaitInsert struct {
	id, label, kind, state string
	key                    uuid.UUID
	eventKey               *string
	filter                 json.RawMessage
	due                    *time.Time
	child                  *string
	invoke                 json.RawMessage
	inputRef               *domain.ValueRef
	matched                *string
}

// decideAll answers each step of the opening: a step in the journal with its row, a new one with what decide
// makes of it. A wait under a branch that lost its group closes as it opens, and takes no event
// (specs/workflowselect).
func (p *workflowOpenPlan) decideAll(ctx context.Context, q *Queries, saved map[uuid.UUID]WorkflowSavedStep) ([]WorkflowSavedStep, error) {
	steps := p.open.Steps
	answers := make([]WorkflowSavedStep, len(steps))
	var err error
	for i := range steps {
		if row, ok := saved[steps[i].Key]; ok {
			answers[i] = row
			continue
		}
		if answers[i], err = p.decide(ctx, q, &steps[i]); err != nil {
			return nil, err
		}
	}
	return answers, nil
}

// decide works out one step: what its waits are, and whether one of them is met already.
func (p *workflowOpenPlan) decide(ctx context.Context, q *Queries, step *WorkflowWaitStep) (WorkflowSavedStep, error) {
	insert := workflowJournalInsert{step: step, state: StepStateWaiting}
	if p.lost[step.Branch] {
		insert.state, insert.errorJSON = StepStateFailed, branchCanceledError
		p.journal = append(p.journal, insert)
		return WorkflowSavedStep{Fresh: true, State: insert.state, Attempt: 1, Error: insert.errorJSON}, nil
	}
	opened, met, label, err := p.openStepWaits(ctx, q, step)
	if err != nil {
		return WorkflowSavedStep{}, err
	}
	if met != nil {
		insert.state, insert.result, insert.errorJSON = met.state, met.result, met.errorJSON
		insert.decidedBy = selectLabel(step, label)
	}
	for i := range opened {
		if opened[i].child != nil && insert.state == StepStateWaiting {
			insert.child = *opened[i].child
		}
	}
	p.journal = append(p.journal, insert)
	p.waits = append(p.waits, opened...)
	return WorkflowSavedStep{
		Fresh: true, State: insert.state, Attempt: 1, Result: insert.result, Error: insert.errorJSON,
		DecidedBy: insert.decidedBy, ChildRunID: insert.child,
	}, nil
}

// openStepWaits opens the waits of a step in order. The first wait that is met decides a select: it returns that
// result and the label of its branch, and the other waits of the step open nothing.
func (p *workflowOpenPlan) openStepWaits(ctx context.Context, q *Queries, step *WorkflowWaitStep) (opened []workflowWaitInsert, met *workflowWaitMet, label string, err error) {
	for _, spec := range step.Waits {
		wait, done, err := p.openOne(ctx, q, step.Key, spec)
		if err != nil {
			return nil, nil, "", err
		}
		if done != nil {
			if wait == nil {
				return nil, done, spec.Label, nil
			}
			return []workflowWaitInsert{*wait}, done, spec.Label, nil
		}
		if wait != nil {
			opened = append(opened, *wait)
		}
	}
	return opened, nil, "", nil
}

func selectLabel(step *WorkflowWaitStep, label string) string {
	if step.Type == string(domain.StepTypeSelect) {
		return label
	}
	return ""
}

// workflowWaitMet is a wait that is over at its opening.
type workflowWaitMet struct {
	state     string
	result    json.RawMessage
	errorJSON json.RawMessage
}

// openOne decides one wait. It returns the row of the wait to write, if any, and its result when it is met at once.
func (p *workflowOpenPlan) openOne(ctx context.Context, q *Queries, key uuid.UUID, spec WorkflowWaitSpec) (*workflowWaitInsert, *workflowWaitMet, error) {
	wait := &workflowWaitInsert{
		id: uuid.Must(uuid.NewV7()).String(), label: spec.Label, kind: spec.Kind, state: WorkflowWaitOpen, key: key,
	}
	switch spec.Kind {
	case WorkflowWaitSleep:
		if spec.TooLong {
			return nil, failedWait(ErrorTypeWaitTooLong, "a sleep is at most 30 days"), nil
		}
		due := p.run.now.Add(spec.Sleep)
		if spec.Until != nil {
			due = *spec.Until
		}
		// The due time comes from the clock of the database, once. One that passed is met now.
		if !due.After(p.run.now) {
			return nil, &workflowWaitMet{state: StepStateCompleted}, nil
		}
		wait.due = &due
		return wait, nil, nil
	case WorkflowWaitEvent:
		wait.eventKey, wait.filter = &spec.EventKey, spec.Filter
		event, payload, err := p.oldestEvent(ctx, q, spec)
		if err != nil {
			return nil, nil, err
		}
		if event != "" {
			wait.state, wait.matched = WorkflowWaitResolved, &event
			return wait, &workflowWaitMet{state: StepStateCompleted, result: payloadResult(payload)}, nil
		}
		if spec.Timeout > 0 {
			due := p.run.now.Add(spec.Timeout)
			wait.due = &due
		}
		return wait, nil, nil
	case WorkflowWaitInvoke:
		return p.openInvoke(ctx, q, wait, spec)
	default:
		return nil, nil, fmt.Errorf("open workflow wait: unknown kind %q", spec.Kind)
	}
}

// payloadResult is the result of an event wait: the payload, or null for an event that has none.
func payloadResult(payload json.RawMessage) json.RawMessage {
	if len(payload) == 0 {
		return json.RawMessage(jsonNull)
	}
	return payload
}

// jsonNull is the JSON null.
const jsonNull = "null"

// workflowEventPage is how many events one read of an opening returns.
const workflowEventPage = 16

// workflowEventCandidate is an event an opening may give a wait.
type workflowEventCandidate struct {
	id      string
	at      time.Time
	payload json.RawMessage
}

func collectWorkflowEventCandidates(rows pgx.Rows) ([]workflowEventCandidate, error) {
	candidates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (workflowEventCandidate, error) {
		var (
			c       workflowEventCandidate
			payload *string
		)
		err := row.Scan(&c.id, &c.at, &payload)
		c.payload = rawOf(payload)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("read events of a wait: %w", err)
	}
	return candidates, nil
}

// oldestEvent finds the oldest event the wait may take: its key, stored after the run was created, reaching the
// runs of jobs and workflows in the run's environment, not used by the run, and fitting the filter. Its first
// page was read with the journal, after the lock of the key (specs/workflowwait, rule 3); a wait that reads past
// it reads on.
func (p *workflowOpenPlan) oldestEvent(ctx context.Context, q *Queries, spec WorkflowWaitSpec) (id string, payload json.RawMessage, err error) {
	candidates := p.firstEvents[spec.EventKey]
	for {
		for _, c := range candidates {
			if p.taken[c.id] || !fitsFilter(p.fits, spec.Filter, c.payload) {
				continue
			}
			p.taken[c.id] = true
			return c.id, c.payload, nil
		}
		if len(candidates) < workflowEventPage {
			return "", nil, nil
		}
		last := candidates[len(candidates)-1]
		rows, err := q.db.Query(ctx, workflowEventCandidatesSQL, p.projectID, spec.EventKey, p.run.createdAt,
			p.run.environmentID, p.open.RunID, last.at, last.id, workflowEventPage)
		if err != nil {
			return "", nil, fmt.Errorf("read events of a wait: %w", err)
		}
		if candidates, err = collectWorkflowEventCandidates(rows); err != nil {
			return "", nil, err
		}
	}
}

func fitsFilter(fits WaitFilter, filter, payload json.RawMessage) bool {
	if len(filter) == 0 || string(filter) == jsonNull {
		return true
	}
	return fits != nil && fits(filter, payload)
}

// workflowEventCandidatesSQL reads the events a wait of a run may take, oldest first, after a place. An event
// counts from the creation of the run, not from its first claim (design.md section 8.3). Its sender must reach
// the runs of jobs, which workflow runs are counted with, and the environment of the run.
const workflowEventCandidatesSQL = `
SELECT e.id::text, e.received_at, e.payload::text
FROM events e
WHERE e.project_id = $1::uuid AND e.event_key = $2 AND e.received_at >= $3
  AND e.reaches_jobs AND CASE WHEN e.any_environment THEN ($4::uuid = ANY(e.except_environment_ids)) IS NOT TRUE
	ELSE e.environment_id IS NOT DISTINCT FROM $4::uuid END
  AND (e.received_at, e.id) > ($6::timestamptz, $7::uuid)
  AND NOT EXISTS (
	SELECT 1 FROM workflow_run_waits u WHERE u.project_id = $1::uuid AND u.run_id = $5::uuid AND u.matched_event_id = e.id)
ORDER BY e.received_at, e.id
LIMIT $8`

// writeWorkflowOpeningSQL writes the journal rows, the waits and their timers, and renews the lease of the
// attempt, in one statement. The attempt is locked already, and the rows it inserts are new. A wait that is met at
// its opening is written closed, so the event it took counts as used.
var writeWorkflowOpeningSQL = `
WITH steps AS (
	INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, attempt, saved_claim, started_at,
		first_failed_at, result_size, child_run_id, branch, name, kind, state, decided_by, error, result, first_claim)
	SELECT $1::uuid, k.step_key, $2::uuid, k.counter, 1, $3, now(), CASE WHEN k.state = 'failed' THEN now() END,
		COALESCE(octet_length(k.result), 0), k.child::uuid, k.branch, k.name, k.kind, k.state, k.decided_by,
		k.error::json, k.result::json, $3
	FROM unnest($6::uuid[], $7::int[], $8::text[], $9::text[], $10::text[], $11::text[], $12::text[], $13::text[],
		$14::text[], $15::text[]) AS k(step_key, counter, branch, name, kind, state, result, error, child, decided_by)
	ORDER BY k.step_key
	ON CONFLICT (run_id, step_key) DO NOTHING
),
written AS (
	INSERT INTO workflow_run_waits (id, run_id, step_key, label, project_id, environment_id, kind, state,
		event_key, filter, due_at, child_run_id, invoke, matched_event_id, closed_at)
	SELECT k.id::uuid, $1::uuid, k.step_key, k.label, $2::uuid, $4::uuid, k.kind, k.state, k.event_key,
		k.filter::jsonb, k.due_at, k.child::uuid, k.invoke::json, k.matched::uuid,
		CASE WHEN k.state <> 'open' THEN now() END
	FROM unnest($16::text[], $17::uuid[], $18::text[], $19::text[], $20::text[], $21::text[], $22::text[],
		$23::timestamptz[], $24::text[], $25::text[], $26::text[])
		AS k(id, step_key, label, kind, state, event_key, filter, due_at, child, invoke, matched)
	ORDER BY k.step_key, k.label
	RETURNING id, kind, state, due_at, project_id, environment_id
),
wait_timers AS (
	` + timerInsert(`SELECT CASE WHEN w.kind = 'invoke' THEN 'workflow_invoke' ELSE 'workflow_wait' END, w.id::text,
		w.project_id, w.environment_id, CASE WHEN w.kind = 'invoke' THEN now() ELSE w.due_at END
	FROM written w WHERE w.state = 'open' AND (w.kind = 'invoke' OR w.due_at IS NOT NULL)`) + `
),
lease AS (
	UPDATE run_attempts SET saved_steps = true, heartbeat_at = now()
	WHERE run_id = $1::uuid AND attempt_number = $5 AND claim_generation = $3 AND outcome IS NULL
)
SELECT 1`

// writeWorkflowOpening writes the journal rows, the waits and their timers, and renews the lease of the attempt.
func (q *Queries) writeWorkflowOpening(ctx context.Context, p *workflowOpenPlan) error {
	n := len(p.journal)
	keys, counters := make([]uuid.UUID, n), make([]int32, n)
	branches, names, kinds, states := make([]string, n), make([]string, n), make([]string, n), make([]string, n)
	results, errs, children, decided := make([]*string, n), make([]*string, n), make([]*string, n), make([]*string, n)
	for i, row := range p.journal {
		keys[i], counters[i] = row.step.Key, int32(row.step.Counter) //nolint:gosec // Checked before the save.
		branches[i], names[i], kinds[i], states[i] = row.step.Branch, row.step.Name, row.step.Type, row.state
		results[i], errs[i] = jsonText(row.result), jsonText(row.errorJSON)
		if row.child != "" {
			children[i] = &row.child
		}
		if row.decidedBy != "" {
			decided[i] = &row.decidedBy
		}
	}
	m := len(p.waits)
	ids, labels, waitKinds, waitStates := make([]string, m), make([]string, m), make([]string, m), make([]string, m)
	waitKeys := make([]uuid.UUID, m)
	eventKeys, filters, waitChildren, invokes, matched := make([]*string, m), make([]*string, m), make([]*string, m),
		make([]*string, m), make([]*string, m)
	dues := make([]*time.Time, m)
	for i := range p.waits {
		w := &p.waits[i]
		ids[i], labels[i], waitKinds[i], waitStates[i], waitKeys[i] = w.id, w.label, w.kind, w.state, w.key
		eventKeys[i], filters[i], waitChildren[i], invokes[i], matched[i] = w.eventKey, jsonText(w.filter), w.child,
			jsonText(w.invoke), w.matched
		dues[i] = w.due
	}
	if _, err := q.db.Exec(ctx, writeWorkflowOpeningSQL,
		p.open.RunID, p.projectID, p.open.Claim, p.run.environmentID, p.open.Attempt,
		keys, counters, branches, names, kinds, states, results, errs, children, decided,
		ids, waitKeys, labels, waitKinds, waitStates, eventKeys, filters, dues, waitChildren, invokes, matched); err != nil {
		return fmt.Errorf("save steps that wait: %w", err)
	}
	return nil
}
