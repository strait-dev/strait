package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// enqueueAdmitter takes a project's enqueue token on its own, outside any
// transaction of the request.
type enqueueAdmitter interface {
	AdmitEnqueue(ctx context.Context, projectID string) error
}

// leasePreparer tops up a project's rate limit lease with no transaction held.
type leasePreparer interface {
	PrepareLeases(ctx context.Context, projectIDs []string)
}

// What follows the id in the path of a request that creates runs.
const (
	triggerAction     = "trigger"
	bulkTriggerAction = "trigger/bulk"
)

// isPipelineTriggerRequest reports whether r triggers a pipeline, which creates the runs of its
// first steps in the request's transaction.
func isPipelineTriggerRequest(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	rest, ok := strings.CutPrefix(strings.TrimSuffix(r.URL.Path, "/"), "/v1/pipelines/")
	if !ok {
		return false
	}
	pipelineID, tail, ok := strings.Cut(rest, "/")
	return ok && pipelineID != "" && tail == triggerAction
}

// isEventSendRequest reports whether r sends or dispatches an event, which creates the
// runs that wait for it.
func isEventSendRequest(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	rest, ok := strings.CutPrefix(strings.TrimSuffix(r.URL.Path, "/"), "/v1/events/")
	return ok && (rest == "dispatch" || strings.HasSuffix(rest, "/send"))
}

// usesTriggerPool reports whether r runs on the trigger pool: a trigger of a job or a
// pipeline, single or bulk, a trigger of a workflow, or an event send. A workflow trigger
// with a large input stores it and holds the run limits under the same mark. It reads the
// path alone, because the request is admitted before it is routed.
func usesTriggerPool(r *http.Request) bool {
	if _, job := triggeredJobID(r); job {
		return true
	}
	if _, workflow := triggeredWorkflowRef(r); workflow {
		return true
	}
	return isPipelineTriggerRequest(r) || isEventSendRequest(r)
}

// markTriggers gives a request that creates runs a context that runs it on the trigger
// pool.
func markTriggers(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if usesTriggerPool(r) {
			r = r.WithContext(store.TriggerContext(r.Context()))
		}
		next.ServeHTTP(w, r)
	})
}

// prepareLeaseBeforeTx tops up the project's rate limit lease for a request that triggers a
// pipeline, before the request begins its transaction. The request then spends tokens from the
// process lease and takes none from the bucket row, which it would otherwise lock until it commits
// while every other trigger of the project waits for the row and holds a connection meanwhile.
//
// Nothing is spent and nothing is refused here: the tokens stay the project's, in memory, and the
// enqueue in the transaction still asks the bucket when the lease is empty. A caller without the
// permission to trigger prepares nothing.
func (s *Server) prepareLeaseBeforeTx(r *http.Request, projectID string) {
	ctx := r.Context()
	if s.leasePreparer == nil || !isPipelineTriggerRequest(r) || !s.hasProjectPermission(ctx, domain.ScopePipelinesTrigger) {
		return
	}
	prepareCtx, cancel := context.WithTimeout(store.ProjectScopedContext(ctx, projectID), databaseAdmissionOperationTimeout)
	defer cancel()
	s.leasePreparer.PrepareLeases(prepareCtx, []string{projectID})
}

// isSingleTriggerRequest reports whether r triggers one run of a job.
func isSingleTriggerRequest(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	rest, ok := strings.CutPrefix(strings.TrimSuffix(r.URL.Path, "/"), "/v1/jobs/")
	if !ok {
		return false
	}
	jobID, tail, ok := strings.Cut(rest, "/")
	return ok && jobID != "" && tail == triggerAction
}

// admitEnqueueBeforeTx takes the project's enqueue token for a request that
// triggers one run, before the request begins its transaction. It returns the
// context to run the request with, and false when it already answered.
//
// The token is taken in a statement of its own: the bucket row is locked for
// that statement, not until the request commits, so triggers of one project do
// not queue on the row while each holds a connection of the pool. With a lease
// in the process most triggers take no statement at all. The request holds no
// connection while it waits for a refill, and holds one at a time afterwards.
//
// A caller without the permission to trigger takes nothing: the request goes on
// to be refused, and a key that may not trigger cannot spend the bucket of a
// project that may. A trigger with a large payload took its token before it stored
// the payload. A token the request does not spend is not given back.
func (s *Server) admitEnqueueBeforeTx(w http.ResponseWriter, r *http.Request, projectID string) (context.Context, bool) {
	ctx := r.Context()
	if s.enqueueAdmitter == nil || ctx.Value(enqueueAdmittedKey{}) != nil || !isSingleTriggerRequest(r) || !s.hasProjectPermission(ctx, domain.ScopeJobsTrigger) {
		return ctx, true
	}
	admitCtx, cancel := context.WithTimeout(store.ProjectScopedContext(ctx, projectID), databaseAdmissionOperationTimeout)
	err := s.enqueueAdmitter.AdmitEnqueue(admitCtx, projectID)
	cancel()
	if err == nil {
		s.recordEnqueueAdmission(ctx, "admitted")
		return queue.WithAdmittedEnqueue(ctx, projectID, 1), true
	}
	if apiErr := enqueueAPIError(err); apiErr != nil {
		if typed, ok := errors.AsType[*typedAPIError](apiErr); ok {
			s.recordEnqueueAdmission(ctx, "throttled")
			for key, value := range typed.headers {
				w.Header().Set(key, value)
			}
			respondError(w, r, typed.status, typed.apiError)
			return ctx, false
		}
	}
	s.recordEnqueueAdmission(ctx, fieldError)
	if s.databaseAdmission429Enabled() && isRetryableDatabaseAdmissionError(err) {
		slog.Info("retryable enqueue admission failure", fieldProjectID, projectID, fieldError, err)
		respondDatabaseAdmission429(w, r)
		return ctx, false
	}
	respondServerError(w, r, "failed to admit the trigger", err)
	return ctx, false
}

func (s *Server) recordEnqueueAdmission(ctx context.Context, outcome string) {
	if s.enqueueAdmissions != nil {
		s.enqueueAdmissions.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
	}
}
