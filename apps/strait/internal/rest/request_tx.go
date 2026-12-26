package rest

import (
	"context"
	"net/http"
	"sync"

	"strait/internal/domain"
)

// The request transaction opened by rlsTxMiddleware ends in a commit or a
// rollback decided by the response status. The hooks below let code that runs
// inside a handler (cache announcements, idempotency release) act on that
// outcome after it is known.

type txCompletionHooks struct {
	mu            sync.Mutex
	afterCommit   []func(context.Context)
	afterRollback []func(context.Context)
	afterEnd      []func()
	// afterEndAudits hands audit events over without allocating a closure per
	// event; server is the server that submits them at the end.
	afterEndAudits []*domain.AuditEvent
	server         *Server
	ended          bool
	commitOnError  bool
}

// rollsBackRequestTx reports whether the request transaction is rolled back
// for a response with this status. Every status of 400 or more rolls it back,
// so a refused request keeps none of its writes; a 5xx from a handler that
// called commitRequestTxOnServerError is the one answer that commits.
func rollsBackRequestTx(status int, hooks *txCompletionHooks) bool {
	if status < http.StatusBadRequest {
		return false
	}
	if status >= http.StatusInternalServerError {
		return !hooks.commitsOnServerError()
	}
	return true
}

// commitRequestTxOnServerError makes the request transaction commit although the
// response is a 5xx. Only a handler whose writes must stand, and whose status
// only asks the caller to send the request again, may call it.
func commitRequestTxOnServerError(ctx context.Context) {
	hooks, ok := ctx.Value(ctxTxCompletionHooksKey).(*txCompletionHooks)
	if !ok || hooks == nil {
		return
	}
	hooks.mu.Lock()
	defer hooks.mu.Unlock()
	hooks.commitOnError = true
}

func (h *txCompletionHooks) commitsOnServerError() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.commitOnError
}

func registerTxCompletionHooks(ctx context.Context, afterCommit, afterRollback func(context.Context)) bool {
	hooks, ok := ctx.Value(ctxTxCompletionHooksKey).(*txCompletionHooks)
	if !ok || hooks == nil {
		return false
	}
	hooks.add(afterCommit, afterRollback)
	return true
}

// afterRequestTxAudit queues ev to be submitted once the request transaction
// has ended, after the other completion hooks. It reports false when ctx holds
// no request transaction that is still open, and the caller submits ev itself.
func (s *Server) afterRequestTxAudit(ctx context.Context, ev *domain.AuditEvent) bool {
	hooks, ok := ctx.Value(ctxTxCompletionHooksKey).(*txCompletionHooks)
	if !ok || hooks == nil {
		return false
	}
	hooks.mu.Lock()
	defer hooks.mu.Unlock()
	if hooks.ended {
		return false
	}
	hooks.server = s
	hooks.afterEndAudits = append(hooks.afterEndAudits, ev)
	return true
}

// runEnd runs what waits for the transaction to have ended.
func (h *txCompletionHooks) runEnd() {
	h.mu.Lock()
	waiting := h.afterEnd
	audits := h.afterEndAudits
	server := h.server
	h.afterEnd = nil
	h.afterEndAudits = nil
	h.ended = true
	h.mu.Unlock()
	for _, fn := range waiting {
		fn()
	}
	if server != nil {
		for _, ev := range audits {
			server.submitAuditEvent(ev)
		}
	}
}

func (h *txCompletionHooks) add(afterCommit, afterRollback func(context.Context)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if afterCommit != nil {
		h.afterCommit = append(h.afterCommit, afterCommit)
	}
	if afterRollback != nil {
		h.afterRollback = append(h.afterRollback, afterRollback)
	}
}

func (h *txCompletionHooks) runCommit(ctx context.Context) {
	if h == nil {
		return
	}
	h.mu.Lock()
	hooks := append([]func(context.Context){}, h.afterCommit...)
	h.mu.Unlock()
	for _, hook := range hooks {
		hook(ctx)
	}
	h.runEnd()
}

func (h *txCompletionHooks) runRollback(ctx context.Context) {
	if h == nil {
		return
	}
	h.mu.Lock()
	hooks := append([]func(context.Context){}, h.afterRollback...)
	h.mu.Unlock()
	for _, hook := range hooks {
		hook(ctx)
	}
	h.runEnd()
}
