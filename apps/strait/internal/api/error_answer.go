package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgconn"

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
	// refuse, which needs no line.
	cause error
}

// answerOf is the one reading of an error as a response.
func answerOf(err error) errorAnswer {
	// A 500 that carries its cause is looked at first: the cause may hold a
	// status of its own, which is not this answer's.
	var internal *internalServerError
	if errors.As(err, &internal) {
		return answerOfCause(internal.cause)
	}
	var typed *typedAPIError
	if errors.As(err, &typed) {
		return errorAnswer{status: typed.status, body: typed.apiError, headers: typed.headers}
	}
	var statusErr huma.StatusError
	if errors.As(err, &statusErr) {
		status := statusErr.GetStatus()
		if status >= http.StatusInternalServerError {
			return errorAnswer{status: status, body: APIError{Message: internalErrorMessage}, cause: err}
		}
		return errorAnswer{status: status, body: APIError{Message: statusErr.Error()}}
	}
	return answerOfCause(err)
}

// answerOfCause reads an error that names no status: a value the database or the
// store refused, a write that lost to a concurrent one, or a failure of the
// server.
func answerOfCause(cause error) errorAnswer {
	if status, message, refused := store.RefusalOf(cause); refused {
		return errorAnswer{status: status, body: APIError{Message: message}, cause: cause}
	}
	var pgErr *pgconn.PgError
	if errors.As(cause, &pgErr) && (pgErr.Code == "40P01" || pgErr.Code == "40001") {
		return errorAnswer{status: http.StatusServiceUnavailable, body: APIError{Message: concurrentWriteMessage}, cause: cause}
	}
	return errorAnswer{status: http.StatusInternalServerError, body: APIError{Message: internalErrorMessage}, cause: cause}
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
		"status", a.status, "message", op, "project_id", projectIDFromContext(ctx),
		"request_id", chimw.GetReqID(ctx), "error", a.cause,
	}, attrs...)
	slog.Log(ctx, level, message, attrs...)
}

// itemFailure is what a bulk request says about one item that err failed, and
// whether the fault is the server's rather than the item's. Its cause is logged,
// and a server fault names the request so the line can be found.
func itemFailure(ctx context.Context, op string, err error, attrs ...any) (message string, serverFault bool) {
	answer := answerOf(err)
	answer.log(ctx, op, attrs...)
	if answer.status < http.StatusInternalServerError {
		return answer.body.Message, false
	}
	message = answer.body.Message
	if answer.status == http.StatusInternalServerError {
		message = "internal error"
	}
	return fmt.Sprintf("%s (request id %s)", message, chimw.GetReqID(ctx)), true
}
