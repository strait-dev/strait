package workflowclient

import (
	"encoding/json/jsontext"
	"errors"
	"time"
	"unicode/utf8"
)

// The error types that Strait and its clients give to steps and runs, as errors.json lists them.
const (
	TypeBranchCanceled      = "strait.branch_canceled"
	TypeTargetNotFound      = "strait.target_not_found"
	TypeDepthExceeded       = "strait.depth_exceeded"
	TypeQuotaExceeded       = "strait.quota_exceeded"
	TypeWaitTooLong         = "strait.wait_too_long"
	TypeChildFailed         = "strait.child_failed"
	TypeValueTooLarge       = "strait.value_too_large"
	TypeValueLimit          = "strait.value_limit"
	TypeValueUnavailable    = "strait.value_unavailable"
	TypeNotJSON             = "strait.not_json"
	TypeInvalidStep         = "strait.invalid_step"
	TypeTooManySteps        = "strait.too_many_steps"
	TypeUnsupportedStepType = "strait.unsupported_step_type"
	TypeProtocolError       = "strait.protocol_error"
	TypeCleanupFailed       = "strait.cleanup_failed"
)

// Error is an error of a step or a run as customer code sees it. Customer code returns one to give
// its error a type, data, or retry: false. A failed step returns one, with the key of the step.
type Error struct {
	Type       string
	Message    string
	Data       jsontext.Value
	Retry      *bool // nil means true
	RetryAfter time.Duration
	Reason     string // set by Strait only
	Cut        bool

	step     string // the key of the failed step whose error this is
	childRun string // the run an invoke started, for the error of a failed invoke
}

func (e *Error) Error() string {
	if e.Type == "" {
		return e.Message
	}
	return e.Type + ": " + e.Message
}

// Step returns the key of the step whose saved error this is, or "".
func (e *Error) Step() string { return e.step }

// ChildRunID returns the run that a failed invoke started, whose failure this is, or "". Reason holds how the child
// ended.
func (e *Error) ChildRunID() string { return e.childRun }

func (e *Error) body() *ErrorBody {
	return &ErrorBody{
		Type: e.Type, Message: e.Message, Retry: e.Retry, RetryAfterMS: e.RetryAfter.Milliseconds(),
		Data: e.Data, Reason: e.Reason, Cut: e.Cut,
	}
}

func errorFromBody(body *ErrorBody, step string) *Error {
	if body == nil {
		return &Error{Message: "the step failed", step: step}
	}
	return &Error{
		Type: body.Type, Message: body.Message, Data: body.Data, Retry: body.Retry,
		RetryAfter: time.Duration(body.RetryAfterMS) * time.Millisecond, Reason: body.Reason, Cut: body.Cut, step: step,
	}
}

// errorBodyOf is the wire form of any error that customer code returned. An error that is not an
// *Error has no type. The result keeps the limit of 64 KiB.
func errorBodyOf(err error) *ErrorBody {
	if typed, ok := errors.AsType[*Error](err); ok {
		body := typed.body()
		if typed.Message == "" {
			body.Message = err.Error()
		}
		return cutError(body)
	}
	return cutError(&ErrorBody{Message: err.Error()})
}

// cutError keeps type, message and data within maxErrorBytes together: it drops data first, then
// cuts the message at a character, and marks the error as cut.
func cutError(body *ErrorBody) *ErrorBody {
	if len(body.Type)+len(body.Message)+len(body.Data) <= maxErrorBytes {
		return body
	}
	body.Cut = true
	body.Data = nil
	room := maxErrorBytes - len(body.Type)
	if len(body.Message) > room {
		cut := max(room, 0)
		for cut > 0 && !utf8.RuneStart(body.Message[cut]) {
			cut--
		}
		body.Message = body.Message[:cut]
	}
	return body
}

// retryable reports whether Strait may try the step again: absent means yes.
func (b *ErrorBody) retryable() bool { return b.Retry == nil || *b.Retry }

// clientError is an error the client gives a step or a run, of one of the types above.
func clientError(errorType, message string) *Error {
	return &Error{Type: errorType, Message: message, Retry: new(false)}
}
