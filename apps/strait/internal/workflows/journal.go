package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/groupcommit"
	"strait/internal/store"
)

// SaveStore is what a Saver needs of the database.
type SaveStore interface {
	SaveWorkflowSteps(ctx context.Context, saves []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error)
	SaveWorkflowStepsTakingValues(ctx context.Context, save store.WorkflowSave) (store.WorkflowSaveAnswer, error)
	ReadResolvedWorkflowSteps(ctx context.Context, scope store.ProjectScope, runID string, seen, maxBytes int) ([]store.JournalRow, bool, error)
	GetWorkflowRetryPolicy(ctx context.Context, runID string) (json.RawMessage, error)
	ReadWorkflowRunTimeLeft(ctx context.Context, scope store.TenantScope, runID string) (time.Duration, bool, error)
	ReadWorkflowJournal(ctx context.Context, scope store.ProjectScope, runID string, after uuid.UUID, maxBytes int) (store.JournalPage, error)
}

var _ SaveStore = (*store.Queries)(nil)

// Caller is who sends a save: the claim of one call of one run, inside its project and environment.
type Caller struct {
	RunID, ProjectID string
	// EnvironmentID is empty for a caller of every environment of the project.
	EnvironmentID string
	Attempt       int
	Claim         int64
	// WorkerID and AssignmentID name the task of a worker on its stream, and are empty over HTTP.
	WorkerID, AssignmentID string
	// MaxSteps is the most rows the journal may hold, or 0 for the default.
	MaxSteps int
	// Cleanup is the call of a cleanup run, which saves only steps of type cleanup.
	Cleanup bool
	// Traceparent is the span of the call over HTTP, from its token. A save on a stream is in the trace of the run
	// already.
	Traceparent string
}

// Saver saves the steps of calls. Saves that arrive together share one statement (internal/groupcommit), and a
// lone save goes at once.
type Saver struct {
	db       SaveStore
	group    *groupcommit.Group[store.WorkflowSave, store.WorkflowSaveAnswer]
	policies *policyCache
	cleanups *runFlagCache
	now      func() time.Time
	random   func() float64
	filter   EventFilter
	// schemas checks the input of an invoke of a workflow against the input schema of the child's version.
	schemas *domain.WorkflowInputSchemas
	// values reads the input of an invoke of a workflow sent by reference, for that check.
	values ValueLoader
	// limits are the limits of each project, nil for the defaults.
	limits *LimitsCache
}

const (
	// saveGap is the least time between the starts of two statements of saves, after a statement of more than one.
	// At 2,000 saves a second it cut the commits of each save from 0.21 to 0.52 to 0.12 to 0.16
	// (journal-prototype.md); a lone save after a quiet moment still goes at once.
	saveGap = 2500 * time.Microsecond
	// maxSaveStatementBytes bounds the results of one statement, so one large save does not hold back many small
	// ones. A save of MaxSaveBytes goes alone.
	maxSaveStatementBytes = MaxSaveBytes
	// maxQueuedSaves and maxQueuedSaveBytes bound the saves that wait for a statement. A save over either is
	// answered rate_limited, and the client sends it again after retry_after_ms.
	maxQueuedSaves     = 8 * groupcommit.MaxBatch
	maxQueuedSaveBytes = 32 << 20
	// projectQueueShare is the part of the queue one project may hold: a project over it is answered rate_limited
	// while the saves of other projects still get in.
	projectQueueShare = 4
	// saveStepOverhead stands for the columns of a row besides its result and error.
	saveStepOverhead = 64
	// busyRetryMs is the least delay of a save refused rate_limited; up to as much again is added at random, so
	// the refused clients do not come back together.
	busyRetryMs = 50
	// aloneJitter spreads the saves of a failed statement that each go again alone.
	aloneJitter = 10 * time.Millisecond
)

// saveLimits shapes the statements of the Saver: the gap, the bytes of a statement, turns by project when a
// statement is full, and the bound of the queue (specs/groupcommit).
var saveLimits = groupcommit.Limits[store.WorkflowSave]{
	Gap:           saveGap,
	Size:          saveSize,
	MaxBytes:      maxSaveStatementBytes,
	Key:           func(save store.WorkflowSave) string { return save.ProjectID },
	MaxQueue:      maxQueuedSaves,
	MaxQueueBytes: maxQueuedSaveBytes,
	// One project cannot fill the queue and get every other refused.
	MaxKeyQueue:      maxQueuedSaves / projectQueueShare,
	MaxKeyQueueBytes: maxQueuedSaveBytes / projectQueueShare,
}

// saveSize is about the bytes a save writes.
func saveSize(save store.WorkflowSave) int {
	n := 0
	for i := range save.Steps {
		step := &save.Steps[i]
		n += saveStepOverhead + len(step.Branch) + len(step.Name) + len(step.Result) + len(step.Error)
	}
	return n
}

// NewSaver returns a Saver that writes through db.
func NewSaver(db SaveStore) *Saver {
	return &Saver{
		db:       db,
		group:    groupcommit.NewLimited(db.SaveWorkflowSteps, saveLimits),
		policies: newPolicyCache(policyCacheSize),
		cleanups: newRunFlagCache(policyCacheSize),
		now:      time.Now,
		random:   rand.Float64,
		schemas:  domain.NewWorkflowInputSchemas(0),
	}
}

// Save checks a save, writes it, and answers with the rows as they are now. A *ProtocolError is a refusal and
// saved nothing; any other error says nothing about the rows, and the client sends the same save again. Each save
// is counted by its outcome.
func (s *Saver) Save(ctx context.Context, caller Caller, req *SaveRequest) (*SaveReply, error) {
	reply, err := s.save(ctx, caller, req)
	recordSave(ctx, err)
	if err == nil {
		recordSavedSteps(ctx, caller, req, reply)
	}
	return reply, err
}

// ReadSteps answers GET steps: with seen, the waits that resolved after it; otherwise the page of the journal after
// the key after, or the first page when after is empty. A cursor that is no key is a bad request.
func (s *Saver) ReadSteps(ctx context.Context, caller Caller, after string, seen *int) (*StepsPage, error) {
	scope, err := store.NewProjectScope(caller.ProjectID)
	if err != nil {
		return nil, err
	}
	if seen != nil {
		return s.readResolved(ctx, scope, caller.RunID, *seen)
	}
	page, err := s.readJournalPage(ctx, scope, caller.RunID, after)
	if err == nil {
		recordReplayedSteps(callContext(ctx, caller), caller.RunID, page.Steps)
	}
	return page, err
}

func (s *Saver) save(ctx context.Context, caller Caller, req *SaveRequest) (*SaveReply, error) {
	if err := checkSave(req); err != nil {
		return nil, err
	}
	if err := checkCleanupSave(caller, req); err != nil {
		return nil, err
	}
	if err := s.checkBranches(ctx, caller, req); err != nil {
		return nil, err
	}
	if isWaitSave(req) {
		return s.openWaits(ctx, caller, req)
	}
	save, err := s.prepare(ctx, caller, req)
	if err != nil {
		return nil, err
	}
	crashpoint.Hit(crashpoint.WorkflowBeforeStepSave)
	var answer store.WorkflowSaveAnswer
	if namesValues(save) {
		// A save that names large values goes alone: the take of a value it cannot have rolls back its
		// transaction, which must not be that of other calls.
		answer, err = s.db.SaveWorkflowStepsTakingValues(ctx, save)
		if err != nil {
			err = fmt.Errorf("save workflow steps: %w", err)
		}
	} else {
		answer, err = s.saveInGroup(ctx, save)
	}
	if err != nil {
		return nil, err
	}
	if refusal := refusalOf(answer.Verdict); refusal != nil {
		return nil, refusal
	}
	crashpoint.Hit(crashpoint.WorkflowAfterStepSave)
	return s.reply(ctx, caller, req, save, answer)
}

// saveInGroup writes a save in the statement of a group, or alone when the statement of its group failed.
func (s *Saver) saveInGroup(ctx context.Context, save store.WorkflowSave) (store.WorkflowSaveAnswer, error) {
	answer, err := s.group.Add(ctx, save)
	switch {
	case errors.Is(err, groupcommit.ErrBusy):
		return store.WorkflowSaveAnswer{}, s.busy()
	case err != nil && ctx.Err() != nil:
		return store.WorkflowSaveAnswer{}, fmt.Errorf("save workflow steps: %w", err)
	case err != nil:
		// The statement of a group failed: one save of it may be at fault. This one goes again alone, and is
		// safe to repeat (specs/groupcommit, rule 5). The saves of the group are spread a little, so they do not
		// all reach the database at the same moment.
		if waitErr := s.wait(ctx, time.Duration(s.random()*float64(aloneJitter))); waitErr != nil {
			return store.WorkflowSaveAnswer{}, fmt.Errorf("save workflow steps: %w", errors.Join(err, waitErr))
		}
		answers, aloneErr := s.db.SaveWorkflowSteps(ctx, []store.WorkflowSave{save})
		if aloneErr != nil {
			return store.WorkflowSaveAnswer{}, fmt.Errorf("save workflow steps: %w", errors.Join(err, aloneErr))
		}
		answer = answers[0]
	}
	return answer, nil
}

// readJournalPage reads the page of the journal of runID after the key after, or the first page when after is empty.
func (s *Saver) readJournalPage(ctx context.Context, scope store.ProjectScope, runID, after string) (*StepsPage, error) {
	return ReadJournalPage(ctx, s.db, scope, runID, after)
}

// JournalReader reads the saved steps of a run in the order of their keys.
type JournalReader interface {
	ReadWorkflowJournal(ctx context.Context, scope store.ProjectScope, runID string, after uuid.UUID, maxBytes int) (store.JournalPage, error)
}

// ReadJournalPage returns the page of the journal of a run of the scope after the key after, or the first page when
// after is empty, in the form a call carries it. The caller has checked that it may read the run. A cursor that is no
// key is a *ProtocolError.
func ReadJournalPage(ctx context.Context, db JournalReader, scope store.ProjectScope, runID, after string) (*StepsPage, error) {
	cursor := uuid.Nil
	if after != "" {
		var err error
		if cursor, err = parseStepKey(after); err != nil {
			return nil, refuse(CodeBadRequest, "after", "after is not the key of a step")
		}
	}
	page, err := db.ReadWorkflowJournal(ctx, scope, runID, cursor, MaxSaveBytes)
	if err != nil {
		return nil, err
	}
	out := &StepsPage{}
	if out.Steps, err = journalStepsOf(page.Rows); err != nil {
		return nil, err
	}
	if page.Next != nil {
		out.Next = KeyText(*page.Next)
	}
	return out, nil
}

// busy answers a save that found the queue full: nothing was saved, and the client sends the same save again after
// the delay. Over HTTP and on a stream alike.
func (s *Saver) busy() *ProtocolError {
	refusal := refuse(CodeRateLimited, "", "too many saves wait to be written: send this one again")
	refusal.RetryAfterMs = busyRetryMs + int64(s.random()*busyRetryMs)
	return refusal
}

// wait returns after d, or with the error of ctx when it ends first.
func (s *Saver) wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func refusalOf(verdict store.WorkflowSaveVerdict) *ProtocolError {
	switch verdict {
	case store.WorkflowSaved:
		return nil
	case store.WorkflowClaimLost:
		return refuse(CodeClaimLost, "", "another call holds the run")
	case store.WorkflowRunEnded:
		return refuse(CodeRunEnded, "", "the run has ended")
	case store.WorkflowCodeChanged:
		return refuse(CodeCodeChanged, "met", "the journal has rows the code did not meet")
	case store.WorkflowTooManySteps:
		return refuse(CodeTooManySteps, "steps", "the journal of the run is full")
	case store.WorkflowValueMissing:
		return refuse(CodeValueMissing, "steps", "a step names a value the run did not upload, that is gone, or that has another size or hash")
	default:
		return refuse(CodeInternal, "", "the save has no answer")
	}
}

// prepare turns a checked save into the rows the statement writes. A failed try with tries left is saved as
// running, with the time its next try may start.
func (s *Saver) prepare(ctx context.Context, caller Caller, req *SaveRequest) (store.WorkflowSave, error) {
	save := store.WorkflowSave{
		RunID: caller.RunID, ProjectID: caller.ProjectID, EnvironmentID: caller.EnvironmentID,
		Attempt: caller.Attempt, Claim: caller.Claim, WorkerID: caller.WorkerID, AssignmentID: caller.AssignmentID,
		Met: -1, MaxSteps: caller.MaxSteps, Steps: make([]store.WorkflowStepWrite, len(req.Steps)),
	}
	if save.MaxSteps <= 0 {
		save.MaxSteps = DefaultMaxSteps
	}
	if req.Met != nil {
		save.Met = *req.Met
	}
	for i := range req.Steps {
		row, err := s.stepRow(ctx, caller, &req.Steps[i])
		if err != nil {
			return store.WorkflowSave{}, err
		}
		save.Steps[i] = row
	}
	return save, nil
}

// stepRow is the row the statement writes for one step of a checked save.
func (s *Saver) stepRow(ctx context.Context, caller Caller, step *StepWrite) (store.WorkflowStepWrite, error) {
	row := store.WorkflowStepWrite{
		Key: domain.StepKey(step.Branch, step.Name, step.Counter), Branch: step.Branch, Name: step.Name,
		Counter: step.Counter, Type: step.Type, State: step.State, Attempt: max(step.Attempt, 1),
		Took: time.Duration(step.TookMs) * time.Millisecond, Result: step.Result, DecidedBy: step.DecidedBy,
	}
	ref, err := encodeResultRef(step.ResultRef)
	if err != nil {
		return store.WorkflowStepWrite{}, err
	}
	row.ResultRef = ref
	if step.Error != nil {
		stored := *step.Error
		// The reason belongs to Strait.
		stored.Reason = ""
		encoded, err := json.Marshal(stored)
		if err != nil {
			return store.WorkflowStepWrite{}, fmt.Errorf("encode step error: %w", err)
		}
		row.Error = encoded
		if err := s.decideTry(ctx, caller, step, &row); err != nil {
			return store.WorkflowStepWrite{}, err
		}
	}
	return row, nil
}

// encodeResultRef is the reference of a large result as the journal row holds it, or nil.
func encodeResultRef(ref *domain.ValueRef) (json.RawMessage, error) {
	if ref == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(ref)
	if err != nil {
		return nil, fmt.Errorf("encode step result reference: %w", err)
	}
	return encoded, nil
}

// namesValues reports whether a step of the save names a large value.
func namesValues(save store.WorkflowSave) bool {
	return slices.ContainsFunc(save.Steps, func(step store.WorkflowStepWrite) bool { return step.ResultRef != nil })
}

// decideTry makes a failed try of a run step or of a cleanup running when its retry policy gives it another try
// (WFL-014, WFL-149). The policy is the step's own, or the workflow's, and the delay is computed from it as data
// (WFL-235).
func (s *Saver) decideTry(ctx context.Context, caller Caller, step *StepWrite, row *store.WorkflowStepWrite) error {
	if !mayTryAgain(step) {
		return nil
	}
	raw := step.Retry
	if raw == nil {
		var err error
		if raw, err = s.workflowPolicy(ctx, caller.RunID); err != nil {
			return err
		}
	}
	policy, err := parseRetryPolicy(raw)
	if err != nil {
		// A stored policy that no longer reads gives the step no more tries rather than losing the save.
		return nil //nolint:nilerr // The failed try is saved as failed.
	}
	decision := policy.Next(s.now(), row.Attempt, time.Duration(step.Error.RetryAfterMs)*time.Millisecond, s.random())
	if !decision.Retry() {
		return nil
	}
	if step.Type == string(domain.StepTypeCleanup) {
		// The cleanups go one after another, so a wait past the timeout of the cleanup run would end it before the
		// ones that remain had their turn (specs/workflowcleanup, EachHasItsTurn).
		inTime, err := s.startsInTime(ctx, caller, decision.Wait)
		if err != nil || !inTime {
			return err
		}
	}
	row.State, row.NextTry = StepRunning, decision.Wait
	return nil
}

// startsInTime reports whether a try that waits for wait starts before the run of the caller times out.
func (s *Saver) startsInTime(ctx context.Context, caller Caller, wait time.Duration) (bool, error) {
	scope, err := store.NewProjectScope(caller.ProjectID)
	if err != nil {
		return false, err
	}
	left, limited, err := s.db.ReadWorkflowRunTimeLeft(ctx, scope, caller.RunID)
	if err != nil {
		return false, err
	}
	return !limited || wait < left, nil
}

// mayTryAgain reports whether a failed step is of a type that has tries, with an error that allows another.
func mayTryAgain(step *StepWrite) bool {
	if step.Type != string(domain.StepTypeRun) && step.Type != string(domain.StepTypeCleanup) {
		return false
	}
	return (step.Error.Retry == nil || *step.Error.Retry) && !neverRetried(step.Error.Type)
}

// neverRetried reports the error types of Strait that another try cannot help.
func neverRetried(errorType string) bool {
	switch errorType {
	case "strait.value_too_large", "strait.value_limit", "strait.not_json", "strait.invalid_step":
		return true
	}
	return false
}

func (s *Saver) workflowPolicy(ctx context.Context, runID string) (json.RawMessage, error) {
	if raw, ok := s.policies.get(runID); ok {
		return raw, nil
	}
	raw, err := s.db.GetWorkflowRetryPolicy(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("read the retry policy of the workflow: %w", err)
	}
	s.policies.put(runID, raw)
	return raw, nil
}

// reply builds the answer of a save that was taken, with the waits that resolved since the client's seen.
func (s *Saver) reply(ctx context.Context, caller Caller, req *SaveRequest, save store.WorkflowSave, answer store.WorkflowSaveAnswer) (*SaveReply, error) {
	out := &SaveReply{Saved: make([]SavedStep, len(answer.Steps)), Pause: answer.Pause}
	for i := range answer.Steps {
		saved, err := savedStepOf(&answer.Steps[i])
		if err != nil {
			return nil, err
		}
		out.Saved[i] = saved
	}
	if answer.WaitsResolved > req.Seen {
		scope, err := store.NewProjectScope(save.ProjectID)
		if err != nil {
			return nil, err
		}
		resolved, err := s.readResolved(ctx, scope, caller.RunID, req.Seen)
		if err != nil {
			return nil, err
		}
		out.Resolved, out.Seen, out.More = resolved.Steps, resolved.Seen, resolved.More
	}
	return out, nil
}

func savedStepOf(row *store.WorkflowSavedStep) (SavedStep, error) {
	saved := SavedStep{
		Fresh: row.Fresh, State: row.State, Attempt: row.Attempt, Result: row.Result, DecidedBy: row.DecidedBy,
		TimedOut: row.TimedOut,
	}
	if row.State == StepRunning {
		saved.RetryInMs = msPointer(row.RetryIn)
	}
	if row.ChildRunID != "" {
		saved.Child = &ChildRun{RunID: row.ChildRunID}
	}
	var err error
	if saved.ResultRef, err = valueRefOf(row.ResultRef); err != nil {
		return SavedStep{}, err
	}
	if saved.Error, err = stepErrorOf(row.Error); err != nil {
		return SavedStep{}, err
	}
	return saved, nil
}

func journalStepOf(row *store.JournalRow) (JournalStep, error) {
	step := JournalStep{
		Branch: row.Branch, Name: row.Name, Counter: row.Counter, Type: row.Type, State: row.State, Attempt: row.Attempt,
		Result: row.Result, Order: row.Order, DecidedBy: row.DecidedBy, TimedOut: row.TimedOut,
	}
	if row.State == StepRunning {
		step.RetryInMs = msPointer(row.RetryIn)
	}
	if row.ChildRunID != "" {
		step.Child = &ChildRun{RunID: row.ChildRunID}
	}
	var err error
	if step.ResultRef, err = valueRefOf(row.ResultRef); err != nil {
		return JournalStep{}, err
	}
	if step.Error, err = stepErrorOf(row.Error); err != nil {
		return JournalStep{}, err
	}
	return step, nil
}

func valueRefOf(raw json.RawMessage) (*domain.ValueRef, error) {
	if raw == nil {
		return nil, nil //nolint:nilnil // No reference.
	}
	var ref domain.ValueRef
	if err := json.Unmarshal(raw, &ref); err != nil {
		return nil, fmt.Errorf("read a step reference: %w", err)
	}
	return &ref, nil
}

func stepErrorOf(raw json.RawMessage) (*StepError, error) {
	if raw == nil {
		return nil, nil //nolint:nilnil // No error.
	}
	var e StepError
	if err := json.Unmarshal(raw, &e); err != nil {
		return nil, fmt.Errorf("read a step error: %w", err)
	}
	return &e, nil
}

// policyCacheSize bounds the retry policies kept in memory. A policy is read only for a failed try.
const policyCacheSize = 4096

// policyCache keeps the retry policy of the workflow of a run. A version never changes, so neither does the
// policy of a run. A full cache starts over: it holds no more than its size.
type policyCache struct {
	mu   sync.Mutex
	size int
	byID map[string]json.RawMessage
}

func newPolicyCache(size int) *policyCache {
	return &policyCache{size: size, byID: make(map[string]json.RawMessage)}
}

func (c *policyCache) get(runID string) (json.RawMessage, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	raw, ok := c.byID[runID]
	return raw, ok
}

func (c *policyCache) put(runID string, raw json.RawMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.byID) >= c.size {
		clear(c.byID)
	}
	c.byID[runID] = raw
}

// runFlagCache keeps a flag of a run that never changes, such as whether it is a cleanup run. A full cache starts
// over: it holds no more than its size.
type runFlagCache struct {
	mu   sync.Mutex
	size int
	byID map[string]bool
}

func newRunFlagCache(size int) *runFlagCache {
	return &runFlagCache{size: size, byID: make(map[string]bool)}
}

func (c *runFlagCache) get(runID string) (flag, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	flag, ok = c.byID[runID]
	return flag, ok
}

func (c *runFlagCache) put(runID string, flag bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.byID) >= c.size {
		clear(c.byID)
	}
	c.byID[runID] = flag
}

// readResolved answers GET steps?seen=N: the waits of the run that resolved after seen.
func (s *Saver) readResolved(ctx context.Context, scope store.ProjectScope, runID string, seen int) (*StepsPage, error) {
	if seen < 0 {
		return nil, refuse(CodeBadRequest, "seen", "seen must not be negative")
	}
	rows, more, err := s.db.ReadResolvedWorkflowSteps(ctx, scope, runID, seen, MaxSaveBytes)
	if err != nil {
		return nil, err
	}
	out := &StepsPage{More: more, Seen: seen}
	if out.Steps, err = journalStepsOf(rows); err != nil {
		return nil, err
	}
	for i := range rows {
		out.Seen = max(out.Seen, rows[i].ResolvedSeq)
	}
	return out, nil
}

// journalStepsOf returns rows as the wire has them, never nil.
func journalStepsOf(rows []store.JournalRow) ([]JournalStep, error) {
	steps := make([]JournalStep, 0, len(rows))
	for i := range rows {
		step, err := journalStepOf(&rows[i])
		if err != nil {
			return nil, err
		}
		steps = append(steps, step)
	}
	return steps, nil
}
