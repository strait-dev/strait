package rest

import "net/http"

// ErrorCode is a way an operation can fail, as its entry lists it. The zero value is not a code.
type ErrorCode int

// The codes an entry can list. CodeAny is for a route whose failures are not listed one by one.
const (
	_ ErrorCode = iota
	CodeAny
	CodeBadRequest
	CodeAuthenticationRequired
	CodeForbidden
	CodeNotFound
	CodeConflict
	CodeGone
	CodeLengthRequired
	CodePayloadTooLarge
	CodeValidationFailed
	CodeRateLimited
	CodeInternalError
	CodeNotImplemented
	CodeServiceUnavailable
	CodeGatewayTimeout
	CodeBadGateway
)

// status is the HTTP status the code is answered with, and 0 for CodeAny, which stands for no one status.
func (c ErrorCode) status() int {
	return map[ErrorCode]int{
		CodeBadRequest:             http.StatusBadRequest,
		CodeAuthenticationRequired: http.StatusUnauthorized,
		CodeForbidden:              http.StatusForbidden,
		CodeNotFound:               http.StatusNotFound,
		CodeConflict:               http.StatusConflict,
		CodeGone:                   http.StatusGone,
		CodeLengthRequired:         http.StatusLengthRequired,
		CodePayloadTooLarge:        http.StatusRequestEntityTooLarge,
		CodeValidationFailed:       http.StatusUnprocessableEntity,
		CodeRateLimited:            http.StatusTooManyRequests,
		CodeInternalError:          http.StatusInternalServerError,
		CodeNotImplemented:         http.StatusNotImplemented,
		CodeServiceUnavailable:     http.StatusServiceUnavailable,
		CodeGatewayTimeout:         http.StatusGatewayTimeout,
		CodeBadGateway:             http.StatusBadGateway,
	}[c]
}

// statusesOf is the statuses of the codes, without CodeAny. With none the OpenAPI file has one answer for every
// error.
func statusesOf(codes []ErrorCode) []int {
	statuses := make([]int, 0, len(codes))
	for _, code := range codes {
		if status := code.status(); status != 0 {
			statuses = append(statuses, status)
		}
	}
	return statuses
}
