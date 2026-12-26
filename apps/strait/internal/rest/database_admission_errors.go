package rest

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

const databaseAdmissionRetryAfterSeconds = 1

func isRetryableDatabaseAdmissionError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if _, shed := errors.AsType[*dbShedError](err); shed || pgconn.Timeout(err) || pgconn.SafeToRetry(err) {
		return true
	}
	if isRetryableDatabaseAdmissionMessage(err) {
		return true
	}

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}

	switch pgErr.Code {
	case "25P02", // in_failed_sql_transaction
		"40P01", // deadlock_detected
		"53300", // too_many_connections
		"53400", // configuration_limit_exceeded
		"55P03", // lock_not_available
		"57014", // query_canceled
		"57P03": // cannot_connect_now
		return true
	default:
		return len(pgErr.Code) >= 2 && pgErr.Code[:2] == "08"
	}
}

// commitOutcomeUnknown reports a commit that was sent and whose answer did not come, so the work
// may be stored. An error of the server that leaves the session open, or one from before the commit was
// sent, says it is not. A server that ends the session may do so after it stored the commit.
func commitOutcomeUnknown(err error) bool {
	if _, unconnected := errors.AsType[*pgconn.ConnectError](err); unconnected || pgconn.SafeToRetry(err) {
		return false
	}
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
		severity := cmp.Or(answer.SeverityUnlocalized, answer.Severity)
		return severity == "FATAL" || severity == "PANIC"
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		pgconn.Timeout(err) || isRetryableDatabaseAdmissionMessage(err)
}

const commitOutcomeUnknownMessage = "the database did not confirm the request, so it may or may not have been stored; " +
	"send it again with the same Idempotency-Key, or check before you repeat it"

// respondCommitOutcomeUnknown answers a request that may be stored. It is not the 429 of a request
// that was turned away: a caller repeats that one freely, and would do this one twice.
func respondCommitOutcomeUnknown(w http.ResponseWriter, r *http.Request) {
	w.Header().Set(headerRetryAfter, strconv.Itoa(databaseAdmissionRetryAfterSeconds))
	respondError(w, r, http.StatusServiceUnavailable, commitOutcomeUnknownMessage)
}

func isRetryableDatabaseAdmissionMessage(err error) bool {
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"broken pipe",
		"conn closed",
		"connection closed",
		"connection reset by peer",
		"failed to connect",
		"i/o timeout",
		"server closed the connection",
		"unexpected eof",
		"use of closed network connection",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func newDatabaseAdmission429() *typedAPIError {
	retryAfter := strconv.Itoa(databaseAdmissionRetryAfterSeconds)
	return &typedAPIError{
		status: http.StatusTooManyRequests,
		apiError: APIError{
			Code:    ErrorCodeRateLimited,
			Message: "database admission control throttled",
			Details: []string{
				"retry_after_seconds=" + retryAfter,
			},
		},
		headers: map[string]string{
			headerRetryAfter: retryAfter,
		},
	}
}

func (s *Server) databaseAdmission429Enabled() bool {
	return s == nil || s.config == nil || !s.config.DBBackpressureDisabled
}

func respondDatabaseAdmission429(w http.ResponseWriter, r *http.Request) {
	apiErr := newDatabaseAdmission429()
	for key, value := range apiErr.headers {
		w.Header().Set(key, value)
	}
	respondError(w, r, apiErr.status, apiErr.apiError)
}
