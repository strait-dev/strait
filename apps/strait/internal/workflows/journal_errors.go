package workflows

import (
	"fmt"
	"net/http"
)

// The error codes of the routes under /sdk/v1/runs/{run_id}/steps and of StepSaveReply, as
// apps/strait/protocol/workflow/v1/errors.json has them.
const (
	CodeBadRequest          = "bad_request"
	CodeUpgradeRequired     = "upgrade_required"
	CodeServerOlder         = "server_older"
	CodeAuthentication      = "authentication_required"
	CodeForbidden           = "forbidden"
	CodeNotFound            = "not_found"
	CodeClaimLost           = "claim_lost"
	CodeCodeChanged         = "code_changed"
	CodeTooManySteps        = "too_many_steps"
	CodeRunEnded            = "run_ended"
	CodeTooLarge            = "too_large"
	CodeValueMissing        = "value_missing"
	CodeUnsupportedStepType = "unsupported_step_type"
	CodeRateLimited         = "rate_limited"
	CodeInternal            = "internal_error"
	CodeUnavailable         = "service_unavailable"
)

var codeStatus = map[string]int{
	CodeBadRequest:          http.StatusBadRequest,
	CodeUpgradeRequired:     http.StatusBadRequest,
	CodeServerOlder:         http.StatusBadRequest,
	CodeAuthentication:      http.StatusUnauthorized,
	CodeForbidden:           http.StatusForbidden,
	CodeNotFound:            http.StatusNotFound,
	CodeClaimLost:           http.StatusConflict,
	CodeCodeChanged:         http.StatusConflict,
	CodeTooManySteps:        http.StatusConflict,
	CodeRunEnded:            http.StatusGone,
	CodeTooLarge:            http.StatusRequestEntityTooLarge,
	CodeValueMissing:        http.StatusUnprocessableEntity,
	CodeUnsupportedStepType: http.StatusUnprocessableEntity,
	CodeRateLimited:         http.StatusTooManyRequests,
	CodeInternal:            http.StatusInternalServerError,
	CodeUnavailable:         http.StatusServiceUnavailable,
}

// ProtocolError is a refused message. Nothing of it was saved.
type ProtocolError struct {
	Code    string
	Message string
	Field   string
	// RetryAfterMs is set for rate_limited.
	RetryAfterMs int64
}

func (e *ProtocolError) Error() string {
	if e.Field != "" {
		return fmt.Sprintf("%s: %s: %s", e.Code, e.Field, e.Message)
	}
	return e.Code + ": " + e.Message
}

// SpanErrorCode names the refusal for a span. An internal error is a defect (telemetry.SpanCoder).
func (e *ProtocolError) SpanErrorCode() string {
	if e.Code == CodeInternal {
		return ""
	}
	return e.Code
}

// Status is the HTTP status of the error.
func (e *ProtocolError) Status() int {
	if status, ok := codeStatus[e.Code]; ok {
		return status
	}
	return http.StatusInternalServerError
}

// Body is the JSON body of the error.
func (e *ProtocolError) Body(requestID string) ErrorBody {
	return ErrorBody{
		Error:     ErrorDetail{Code: e.Code, Message: e.Message, Field: e.Field, RetryAfterMs: e.RetryAfterMs},
		RequestID: requestID,
	}
}

func refuse(code, field, message string) *ProtocolError {
	return &ProtocolError{Code: code, Field: field, Message: message}
}
