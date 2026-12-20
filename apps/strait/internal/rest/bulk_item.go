package rest

import (
	"cmp"
	"context"
	"fmt"
	"net/http"

	chimw "github.com/go-chi/chi/v5/middleware"

	"strait/internal/store"
)

// itemFailure is what a bulk request says about one item that failed.
type itemFailure struct {
	// err is what failed the item, for the caller that words a refusal itself.
	err     error
	status  int
	code    string
	message string
	details []string
}

// BulkItemError says why one item of a bulk request was not done.
type BulkItemError struct {
	Code    string   `json:"code" doc:"An error code, as of an error answer"`
	Message string   `json:"message"`
	Details []string `json:"details,omitempty"`

	ReplayRunID string `json:"replay_run_id,omitempty" doc:"The run that replayed the dead letter before"`
}

// answer is the failure as the result of the item shows it, nil for an item that was done.
func (f *itemFailure) answer() *BulkItemError {
	if f == nil {
		return nil
	}
	return &BulkItemError{Code: f.code, Message: f.message, Details: f.details}
}

// runItem runs one item of a bulk request. The item has a savepoint of its own,
// so a statement the database refuses leaves the other items to be done. A
// failed item is logged under op, and one that failed through a fault of the
// server names the request, so the line can be found, and keeps the response out
// of the idempotency cache, so a retry with the same key tries it again. It
// returns nil when the item was done.
func (s *Server) runItem(ctx context.Context, op string, fn func(context.Context) error, attrs ...any) *itemFailure {
	err := s.inSavepoint(ctx, nil, func(itemCtx context.Context, _ store.DBTX) error {
		return fn(itemCtx)
	})
	if err == nil {
		return nil
	}
	answer := answerOf(err)
	// A request that is refused as a whole answers its caller with the reason. An
	// item is one line among many, so a refusal the API chose is logged too.
	logged := answer
	logged.cause = cmp.Or(logged.cause, err)
	logged.log(ctx, op, attrs...)
	failure := &itemFailure{err: err, status: answer.status, code: cmp.Or(answer.body.Code, defaultErrorCode(answer.status)), message: answer.body.Message, details: answer.body.Details}
	if answer.status < http.StatusInternalServerError {
		return failure
	}
	forgetIdempotentResult(ctx)
	if answer.status == http.StatusInternalServerError {
		failure.message = "internal error"
	}
	failure.message = fmt.Sprintf("%s (request id %s)", failure.message, chimw.GetReqID(ctx))
	return failure
}
