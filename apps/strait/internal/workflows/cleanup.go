package workflows

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

// Cleanups (step.defer, specs/workflowcleanup). A step.defer is a saved step of type defer, numbered under the lock
// of the attempt that saves it. When the run ends in any way but code_changed, the move that ends it creates one
// cleanup run, due when the lease of the last call ends. Its call carries the journal of the parent: the client walks
// the parent's function over it to collect the cleanup functions, runs nothing of the parent, and runs the cleanups
// from the highest order down, each saved as a step of type cleanup in the journal of the cleanup run.

// ErrTypeCleanupFailed is the error a cleanup call ends with when a cleanup used up its tries.
const ErrTypeCleanupFailed = "strait.cleanup_failed"

// CleanupCall is the part of a call that carries out the cleanups of another run (schemas/call.json, cleanup).
type CleanupCall struct {
	// RunID is the public id of the run whose cleanups run.
	RunID   string        `json:"run_id"`
	Journal []JournalStep `json:"journal"`
	Steps   int           `json:"steps"`
	// Next is where the next page of the parent's journal starts. The client reads it with GET steps?of=parent.
	Next string `json:"next,omitempty"`
}

// cleanupStore reads the parent of a cleanup run. The engine's store has it; a store without it cannot make the
// call of a cleanup run.
type cleanupStore interface {
	GetWorkflowCleanupParent(ctx context.Context, scope store.TenantScope, runID string) (store.WorkflowCleanupParent, error)
}

var _ cleanupStore = (*store.Queries)(nil)

var errNoCleanupStore = errors.New("the store of the engine cannot read the parent of a cleanup run")

// addCleanup puts the parent of a cleanup run and the first page of its journal into the call. A cleanup run has no
// idempotency key of its own: it takes the one of its parent, so a cleanup gets the same key for its customer calls as
// the defer row it carries out. The run is changed too, because the header of the call copies the body.
func (e *Engine) addCleanup(ctx context.Context, scope store.ProjectScope, run *store.WorkflowCallRun, call *CallBody) error {
	if !run.Cleanup {
		return nil
	}
	db, ok := e.db.(cleanupStore)
	if !ok {
		return errNoCleanupStore
	}
	parent, err := db.GetWorkflowCleanupParent(ctx, scope, run.RunID)
	if err != nil {
		return fmt.Errorf("read the parent of the cleanup run: %w", err)
	}
	cleanup, err := e.cleanupCall(ctx, scope, parent.RunID)
	if err != nil {
		return err
	}
	call.Cleanup = cleanup
	if run.IdempotencyKey == "" {
		key := parent.IdempotencyKey
		if key == "" {
			// The parent was triggered without a key: its calls used its public id (callBody).
			key = cleanup.RunID
		}
		run.IdempotencyKey, call.IdempotencyKey = key, key
	}
	return nil
}

func (e *Engine) cleanupCall(ctx context.Context, scope store.ProjectScope, parentID string) (*CleanupCall, error) {
	page, err := e.db.ReadWorkflowJournal(ctx, scope, parentID, uuid.Nil, MaxJournalBytes)
	if err != nil {
		return nil, fmt.Errorf("read the journal of the parent: %w", err)
	}
	publicID, err := publicRunID(parentID)
	if err != nil {
		return nil, err
	}
	cleanup := &CleanupCall{RunID: publicID, Journal: make([]JournalStep, 0, len(page.Rows)), Steps: page.Total}
	for i := range page.Rows {
		step, err := journalStepOf(&page.Rows[i])
		if err != nil {
			return nil, err
		}
		cleanup.Journal = append(cleanup.Journal, step)
	}
	if page.Next != nil {
		cleanup.Next = KeyText(*page.Next)
	}
	return cleanup, nil
}

// ParentStepReader reads the journal of the run whose cleanups a cleanup call carries out. *Saver is one.
type ParentStepReader interface {
	ReadParentSteps(ctx context.Context, caller Caller, after string) (*StepsPage, error)
}

var _ ParentStepReader = (*Saver)(nil)

// ReadParentSteps answers GET steps?of=parent: the page of the parent's journal after the key after. The call has
// the first page and the key of the next one; the client reads the rest here. Only the token of a cleanup call reads
// it, and only the journal of its own parent, found from the run of the token.
func (s *Saver) ReadParentSteps(ctx context.Context, caller Caller, after string) (*StepsPage, error) {
	if !caller.Cleanup {
		return nil, refuse(CodeForbidden, "of", "only a cleanup call reads the journal of its parent")
	}
	db, ok := s.db.(cleanupStore)
	if !ok {
		return nil, errNoCleanupStore
	}
	scope, err := store.NewProjectScope(caller.ProjectID)
	if err != nil {
		return nil, err
	}
	parent, err := db.GetWorkflowCleanupParent(ctx, scope, caller.RunID)
	if errors.Is(err, store.ErrRunNotFound) {
		return nil, refuse(CodeNotFound, "", "the run has no parent whose cleanups it carries out")
	}
	if err != nil {
		return nil, fmt.Errorf("read the parent of the cleanup run: %w", err)
	}
	return s.readJournalPage(ctx, scope, parent.RunID, after)
}

// readParent answers GET steps?of=parent. A read of resolved waits has no parent form.
func (h *StepRoutes) readParent(w http.ResponseWriter, r *http.Request, caller Caller, query url.Values) {
	if query.Get("of") != "parent" {
		writeProtocolError(w, r, refuse(CodeBadRequest, "of", "of is parent or absent"))
		return
	}
	if query.Has("seen") {
		writeProtocolError(w, r, refuse(CodeBadRequest, "seen", "a read of the parent has no seen"))
		return
	}
	reader, ok := h.steps.(ParentStepReader)
	if !ok {
		writeProtocolError(w, r, errNoCleanupStore)
		return
	}
	page, err := reader.ReadParentSteps(r.Context(), caller, query.Get("after"))
	if err != nil {
		writeProtocolError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

// checkCleanupSave keeps the call of a cleanup run to its cleanups: it saves steps of type cleanup and nothing else,
// so a replay of the parent that runs on past its journal cannot start a step of the parent (specs/workflowcleanup,
// NoNewStep), and a step of type cleanup is saved only by such a call. The flag comes from the signed call token, so
// the client cannot drop it; a save on a worker stream has no token and takes the flag of its run (saveStream).
func checkCleanupSave(caller Caller, req *SaveRequest) *ProtocolError {
	for i := range req.Steps {
		isCleanup := req.Steps[i].Type == string(domain.StepTypeCleanup)
		field := fmt.Sprintf("steps[%d].type", i)
		if caller.Cleanup && !isCleanup {
			return refuse(CodeBadRequest, field, "a cleanup call saves only steps of type cleanup")
		}
		if !caller.Cleanup && isCleanup {
			return refuse(CodeBadRequest, field, "only a cleanup call saves steps of type cleanup")
		}
	}
	return nil
}

// cleanupFailed is the end of the call of a cleanup run in which a cleanup used up its tries. The others ran, each
// was saved, and another call would find the same journal, so the cleanup run ends failed at once
// (specs/workflowcleanup, rule 6). The run whose cleanups they were keeps its own end (WFL-Q21). It is for a cleanup
// run only: the function of any other run may throw the same type, which is then an error like every other (rule 9).
func cleanupFailed(o *Outcome) (store.WorkflowCallMove, bool) {
	if o.Error == nil || o.Error.Type != ErrTypeCleanupFailed {
		return store.WorkflowCallMove{}, false
	}
	return store.WorkflowCallMove{
		To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: o.Error.Message,
		Declared: declaredOf(o.Error),
	}, true
}
