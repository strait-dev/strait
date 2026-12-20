package rest

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	chimw "github.com/go-chi/chi/v5/middleware"
)

// internalServerError is a 500 that keeps what failed. The response writer
// answers it with what answerOfCause reads in its cause: a client error when the
// database refused a value the caller sent, and a 500 otherwise. The caller is
// never shown the cause.
type internalServerError struct {
	huma.StatusError

	cause error
}

// internalError is the 500 a handler returns over a failed call. Every 500 with
// an error in hand is built with it, so no cause is lost on the way to the
// response, which logs it once. Wrap cause with what is worth knowing about it
// instead of logging it before the return.
func internalError(msg string, cause error) error {
	return &internalServerError{StatusError: huma.Error500InternalServerError(msg), cause: cause}
}

func (e *internalServerError) Unwrap() error { return e.cause }

// respondServerError answers a request that failed with cause: with the client
// error cause stands for, or with a 500 that says public, which also names the
// operation in the log. It is for handlers that write their own response; a
// typed handler returns internalError.
func respondServerError(w http.ResponseWriter, r *http.Request, public string, cause error) {
	answer := answerOfCause(cause)
	if answer.status == http.StatusInternalServerError {
		answer.body.Message = public
	}
	writeAnswer(w, r, answer, public)
}

// writeAnswer writes an error answer and logs its cause.
//
//nolint:contextcheck // a nil request has no context to inherit.
func writeAnswer(w http.ResponseWriter, r *http.Request, answer errorAnswer, op string) {
	for key, value := range answer.headers {
		w.Header().Set(key, value)
	}
	ctx, path := context.Background(), ""
	if r != nil {
		ctx, path = r.Context(), r.URL.Path
	}
	answer.log(ctx, op, fieldPath, path)
	respondError(w, r, answer.status, answer.body)
}

// requestIDOf returns the request id of r, or "" when it has none.
func requestIDOf(r *http.Request) string {
	if r == nil {
		return ""
	}
	return chimw.GetReqID(r.Context())
}

// lookupError answers a failed read or write of one row. Only the missing row is
// not found: any other failure says nothing about whether the row exists.
func lookupError(err, missing error, notFound, failed string) error {
	if errors.Is(err, missing) {
		return huma.Error404NotFound(notFound)
	}
	return internalError(failed, err)
}
