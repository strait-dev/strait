package worker

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

func classifyError(err error) string {
	if err == nil {
		return domain.ErrorClassUnknown
	}

	// Budget errors take highest priority.
	if isBudgetError(err) {
		return domain.ErrorClassBudget
	}

	// Deadline / timeout.
	if errors.Is(err, context.DeadlineExceeded) {
		return domain.ErrorClassTimeout
	}

	// OOM signals.
	if isOOMError(err) {
		return domain.ErrorClassOOM
	}

	// An answer refused for itself (too large) would be refused again.
	var rejected *dispatch.TargetRejectedError
	if errors.As(err, &rejected) && rejected.Reason != nil {
		return domain.ErrorClassClient
	}

	// Endpoint HTTP status classification.
	var endpointErr *domain.EndpointError
	if errors.As(err, &endpointErr) {
		if class, ok := classifyStatus(endpointErr.StatusCode); ok {
			return class
		}
	}

	// Connection errors.
	if isConnectionError(err) {
		return domain.ErrorClassConnection
	}

	// Generic network errors.
	var netErr net.Error
	if errors.As(err, &netErr) {
		return domain.ErrorClassTransient
	}

	// Context canceled (not deadline) is transient.
	if errors.Is(err, context.Canceled) {
		return domain.ErrorClassTransient
	}

	return domain.ErrorClassUnknown
}

// classifyStatus maps a non-2xx status to its error class. Which statuses are
// worth another attempt is decided by dispatch.TargetRejectedError.Retryable.
func classifyStatus(status int) (string, bool) {
	answer := dispatch.TargetRejectedError{Status: status}
	switch {
	case status == http.StatusTooManyRequests:
		return domain.ErrorClassRateLimited, true
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return domain.ErrorClassAuth, true
	case !answer.Retryable():
		return domain.ErrorClassClient, true
	case status >= http.StatusInternalServerError:
		return domain.ErrorClassServer, true
	case status >= http.StatusBadRequest:
		return domain.ErrorClassTransient, true
	default:
		return "", false
	}
}

func isOOMError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "out of memory") ||
		strings.Contains(msg, "OOM") ||
		strings.Contains(msg, "memory limit exceeded") ||
		strings.Contains(msg, "ENOMEM")
}

func isConnectionError(err error) bool {
	msg := err.Error()
	if strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "i/o timeout") {
		return true
	}
	// A response cut off before it was complete, a name that does not exist, and a
	// failed TLS handshake are all "the target could not be reached".
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var certVerifyErr *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var hostnameErr x509.HostnameError
	var certInvalid x509.CertificateInvalidError
	var recordHeader tls.RecordHeaderError
	if errors.As(err, &certVerifyErr) || errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostnameErr) || errors.As(err, &certInvalid) ||
		errors.As(err, &recordHeader) || strings.Contains(msg, "tls: ") {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr)
}

func isBudgetError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "budget exceeded") ||
		strings.Contains(msg, "cost limit")
}

// errorHash returns a 16-char hex digest of the first 200 runes of an error
// message. Used for poison pill detection to identify identical errors across
// retry attempts without storing the full error string in metadata. Truncates
// by rune so multi-byte UTF-8 sequences are never split mid-character.
func errorHash(errMsg string) string {
	end := len(errMsg)
	runeCount := 0
	for idx := range errMsg {
		if runeCount == 200 {
			end = idx
			break
		}
		runeCount++
	}
	h := sha256.Sum256([]byte(errMsg[:end]))
	var out [16]byte
	hex.Encode(out[:], h[:8])
	return string(out[:])
}

func errorHashForError(err error) string {
	var endpointErr *domain.EndpointError
	if errors.As(err, &endpointErr) {
		return errorHash(fmt.Sprintf("endpoint returned %d", endpointErr.StatusCode))
	}
	return errorHash(err.Error())
}

// shouldRetryForClass and shouldUseFallbackForClass delegate to the canonical
// domain.ErrorClassEnum methods so the retry/fallback policy lives in exactly one
// place. Re-deriving the switch here previously risked silent divergence when a
// new error class was added on only one side.
func shouldRetryForClass(errClass string) bool {
	return domain.ErrorClassEnum(errClass).IsRetryable()
}

func shouldUseFallbackForClass(errClass string) bool {
	return domain.ErrorClassEnum(errClass).IsTransient()
}
