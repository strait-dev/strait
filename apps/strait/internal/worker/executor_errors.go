package worker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/domain"
)

// abandonedTaskError is the failure of a task its worker gave up without an
// answer.
type abandonedTaskError struct{ message string }

func (e *abandonedTaskError) Error() string { return e.message }

// refusedTaskError is the failure of a task that fails the same way on every
// attempt, see workertask.StatusRefused.
type refusedTaskError struct{ message string }

func (e *refusedTaskError) Error() string { return e.message }

// runFailureReason maps a failed call to the reason the run records. Which
// answers are worth another attempt is decided by
// dispatch.TargetRejectedError.Retryable.
//
//nolint:cyclop,gocyclo // one ordered table of failure classes: the order of the cases is the rule
func runFailureReason(err error) domain.FailureReason {
	var rejected *dispatch.TargetRejectedError
	var answered *domain.EndpointError
	var setupErr *dispatch.SetupError
	var abandoned *abandonedTaskError
	var refused *refusedTaskError
	var declared *domain.DeclaredError
	switch {
	case err == nil:
		return domain.FailureReasonJobError
	case errors.As(err, &declared):
		// First, because its text is the customer's and may read like any of those below.
		return answerFailureReason(dispatch.TargetRejectedError{Declared: declared})
	case errors.Is(err, dispatch.ErrTargetBlocked), isBudgetError(err):
		// A spent budget stays spent on the next attempt.
		return domain.FailureReasonNonRetryable
	case errors.Is(err, dispatch.ErrWorkerLost):
		return domain.FailureReasonCrash
	case errors.Is(err, dispatch.ErrTargetUnreachable), errors.Is(err, dispatch.ErrNoWorkerAvailable):
		return domain.FailureReasonUnreachable
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, dispatch.ErrCallTimedOut):
		return domain.FailureReasonJobError
	case isOOMError(err):
		// The same input runs out of memory again (RUNS-114).
		return domain.FailureReasonNonRetryable
	case errors.As(err, &refused):
		return domain.FailureReasonNonRetryable
	case errors.As(err, &abandoned):
		return domain.FailureReasonCrash
	case errors.As(err, &rejected):
		return answerFailureReason(*rejected)
	case errors.As(err, &answered):
		return answerFailureReason(dispatch.TargetRejectedError{Status: answered.StatusCode})
	case isBadAnswer(err):
		return domain.FailureReasonJobError
	case errors.As(err, &setupErr), errors.Is(err, context.Canceled):
		return domain.FailureReasonSystemError
	case isConnectionError(err):
		return domain.FailureReasonUnreachable
	default:
		return domain.FailureReasonJobError
	}
}

// isBadAnswer reports an answer that arrived and that the run may not end with.
func isBadAnswer(err error) bool {
	return errors.Is(err, dispatch.ErrBadResult) || errors.Is(err, dispatch.ErrBadReference) ||
		errors.Is(err, dispatch.ErrUnstorableResult)
}

func answerFailureReason(answer dispatch.TargetRejectedError) domain.FailureReason {
	if !answer.Retryable() {
		return domain.FailureReasonNonRetryable
	}
	return domain.FailureReasonJobError
}

// fallbackWorthTrying reports whether the fallback endpoint is called after the
// primary failed: the primary could not be reached, ran out of time, or asked
// to be tried again later. A server error or a refused answer is the job's own
// failure and gets no second target.
func fallbackWorthTrying(err error) bool {
	var rejected *dispatch.TargetRejectedError
	var answered *domain.EndpointError
	var netErr net.Error
	var declared *domain.DeclaredError
	switch {
	case errors.As(err, &declared):
		return false
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return true
	case errors.As(err, &rejected) && rejected.Reason != nil:
		return false
	case errors.As(err, &answered):
		answer := dispatch.TargetRejectedError{Status: answered.StatusCode}
		return answered.StatusCode >= http.StatusBadRequest &&
			answered.StatusCode < http.StatusInternalServerError && answer.Retryable()
	default:
		return err != nil && (isConnectionError(err) || errors.As(err, &netErr))
	}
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
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return true
	}
	if isTLSError(err) || strings.Contains(msg, "tls: ") {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr)
}

// isTLSError reports a handshake or a certificate that failed.
func isTLSError(err error) bool {
	var certVerifyErr *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var hostnameErr x509.HostnameError
	var certInvalid x509.CertificateInvalidError
	var recordHeader tls.RecordHeaderError
	return errors.As(err, &certVerifyErr) || errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostnameErr) || errors.As(err, &certInvalid) ||
		errors.As(err, &recordHeader)
}

// errorHashRunes is how much of an error message identifies it.
const errorHashRunes = 200

// errorHash returns a 16-char hex digest of the first 200 runes of an error
// message. Used for poison pill detection to identify identical errors across
// retry attempts without storing the full error string in metadata. Truncates
// by rune so multi-byte UTF-8 sequences are never split mid-character.
func errorHash(errMsg string) string {
	end := len(errMsg)
	runeCount := 0
	for idx := range errMsg {
		if runeCount == errorHashRunes {
			end = idx
			break
		}
		runeCount++
	}
	h := straitcrypto.SHA256String(errMsg[:end])
	var out [16]byte
	hex.Encode(out[:], h[:8])
	return string(out[:])
}

func errorHashForError(err error) string {
	if declared, ok := errors.AsType[*domain.DeclaredError](err); ok {
		return errorHash(declared.Error())
	}
	if endpointErr, ok := errors.AsType[*domain.EndpointError](err); ok {
		return errorHash(fmt.Sprintf("endpoint returned %d", endpointErr.StatusCode))
	}
	return errorHash(err.Error())
}

// The markers match whole words: "ROOM" is not "OOM".
var (
	oomMarkers    = regexp.MustCompile(`\b(?:out of memory|OOM|OOMKilled|memory limit exceeded|ENOMEM)\b`)
	budgetMarkers = regexp.MustCompile(`\b(?:budget exceeded|cost limit)\b`)
)

func isOOMError(err error) bool {
	return oomMarkers.MatchString(err.Error())
}

func isBudgetError(err error) bool {
	return budgetMarkers.MatchString(err.Error())
}
