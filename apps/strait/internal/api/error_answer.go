package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	chimw "github.com/go-chi/chi/v5/middleware"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

const (
	internalErrorMessage   = "internal server error"
	concurrentWriteMessage = "the request conflicted with a concurrent write; retry it"
)

// errorAnswer is what a request, or one item of a bulk request, is told about
// the error that failed it.
type errorAnswer struct {
	status  int
	body    APIError
	headers map[string]string
	// cause is what the log records. It is nil when the API itself chose to
	// refuse, which needs no line outside a bulk request.
	cause error
}

// answerOf is the one reading of an error as a response.
func answerOf(err error) errorAnswer {
	// A 500 that carries its cause is looked at first: the cause may hold a
	// status of its own, which is not this answer's.
	if internal, ok := errors.AsType[*internalServerError](err); ok {
		return answerOfCause(internal.cause)
	}
	if typed, ok := errors.AsType[*typedAPIError](err); ok {
		return errorAnswer{status: typed.status, body: typed.apiError, headers: typed.headers, cause: typed.cause}
	}
	if statusErr, ok := errors.AsType[huma.StatusError](err); ok {
		status := statusErr.GetStatus()
		if status >= http.StatusInternalServerError {
			return errorAnswer{status: status, body: APIError{Message: internalErrorMessage}, cause: err}
		}
		return errorAnswer{status: status, body: APIError{Message: statusErr.Error()}}
	}
	return answerOfCause(err)
}

// answerOfCause reads an error that names no status: a value the database or the
// store refused, a run of a project that cannot run, a write that lost to a
// concurrent one (or gave up waiting for it), an analytics read ClickHouse did
// not answer, a run that was not admitted, or a failure of the server.
func answerOfCause(cause error) errorAnswer {
	if status, message, refused := store.RefusalOf(cause); refused {
		return errorAnswer{status: status, body: APIError{Message: message}, cause: cause}
	}
	if errors.Is(cause, pipelines.ErrProjectNotRunnable) {
		return errorAnswer{status: http.StatusNotFound, body: APIError{Message: "project not found or not active"}, cause: cause}
	}
	if errors.Is(cause, domain.ErrEnvironmentArchived) {
		return errorAnswer{status: http.StatusConflict, body: APIError{Message: "environment is archived"}, cause: cause}
	}
	if answer, ok := analyticsAnswer(cause); ok {
		return answer
	}
	if isConcurrentWrite(cause) {
		return errorAnswer{status: http.StatusServiceUnavailable, body: APIError{Message: concurrentWriteMessage}, cause: cause}
	}
	if refused, ok := errors.AsType[*typedAPIError](admissionAPIError(cause)); ok {
		return errorAnswer{status: refused.status, body: refused.apiError, headers: refused.headers, cause: refused.cause}
	}
	return errorAnswer{status: http.StatusInternalServerError, body: APIError{Message: internalErrorMessage}, cause: cause}
}

// isConcurrentWrite reports a statement that lost to another transaction, or
// gave up waiting for it: sending the request again may succeed.
func isConcurrentWrite(err error) bool {
	return store.IsTxConflict(err) || errors.Is(store.ClassifyDBError(err), store.ErrLockTimeout)
}

// log records the cause of an answer: a failure of the server as an error, a
// refused value as a warning, so that a constraint the server itself broke is
// visible although the caller is answered with a client error. op names the
// operation.
func (a errorAnswer) log(ctx context.Context, op string, attrs ...any) {
	if a.cause == nil {
		return
	}
	level, message := slog.LevelWarn, "request refused"
	if a.status >= http.StatusInternalServerError {
		level, message = slog.LevelError, "request failed"
	}
	attrs = append([]any{
		fieldStatus, a.status, "message", op, fieldProjectID, projectIDFromContext(ctx),
		fieldRequestID, chimw.GetReqID(ctx), fieldError, a.cause,
	}, attrs...)
	slog.Log(ctx, level, message, attrs...)
}
