package store

import (
	"errors"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"strait/internal/domain"
)

// MalformedIDMessage is what a caller is told about text that is no id of Strait.
const MalformedIDMessage = "invalid id: use the id as Strait gave it, with its prefix"

// The messages of a refusal. None names a table, a constraint or a statement.
const (
	refusedMalformedID      = MalformedIDMessage
	refusedMalformedText    = "invalid request: a value contains characters that cannot be stored"
	refusedUnstorableValue  = "invalid request: a value cannot be stored"
	refusedDuplicate        = "a resource with the same unique value already exists"
	refusedMissingReference = "a referenced resource does not exist"
	refusedReferenceInUse   = "the resource is still referenced by other resources"
)

// RefusalOf reports whether err is the database, or the store, refusing a value
// the caller sent, as opposed to a failure of the server. status and publicMsg
// are what the caller is told. It reads only err: a refusal an operation
// recovered from says nothing about the error it returns later.
//
// This is the one place that maps SQLSTATE classes to a status, so a handler
// never maps a constraint by hand, and a store call needs a sentinel error only
// where the message names the conflict ("a job with this slug already exists").
// An empty id is not read as a refusal: a statement cannot tell an empty value a
// caller sent from one the server lost on the way. A request that takes a list
// of ids can carry an empty one, so its handler checks the list before any
// statement runs.
func RefusalOf(err error) (status int, publicMsg string, ok bool) {
	if err == nil {
		return 0, "", false
	}
	if _, ok := errors.AsType[*domain.InvalidIDError](err); ok {
		return http.StatusBadRequest, refusedMalformedID, true
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgRefusalOf(pgErr)
	}
	// pgx encodes array parameters itself, so a bad element fails before the
	// server sees it. 2950 is uuid and 2951 is uuid[].
	msg := err.Error()
	if (strings.Contains(msg, "(OID 2950)") || strings.Contains(msg, "(OID 2951)")) &&
		!strings.HasSuffix(msg, "cannot parse UUID ") {
		return http.StatusBadRequest, refusedMalformedID, true
	}
	return 0, "", false
}

// pgRefusalOf is RefusalOf for an error the server reported.
func pgRefusalOf(pgErr *pgconn.PgError) (status int, publicMsg string, ok bool) {
	switch pgErr.Code {
	case "22P02":
		if value, found := strings.CutPrefix(pgErr.Message, "invalid input syntax for type uuid: "); found && value != `""` {
			return http.StatusBadRequest, refusedMalformedID, true
		}
		// A JSON document jsonb cannot read, such as one with a lone surrogate.
		if strings.HasPrefix(pgErr.Message, "invalid input syntax for type json") {
			return http.StatusBadRequest, refusedUnstorableValue, true
		}
	// 22P05 is a JSON value jsonb cannot hold, such as the escape of a NUL.
	case "22021", "22P05":
		return http.StatusBadRequest, refusedMalformedText, true
	case sqlStateUniqueViolation:
		return http.StatusConflict, refusedDuplicate, true
	case sqlStateForeignKeyViolation:
		if namesMissingRow(pgErr) {
			return http.StatusBadRequest, refusedMissingReference, true
		}
		return http.StatusConflict, refusedReferenceInUse, true
	}
	if isDataException(pgErr.Code) {
		return http.StatusBadRequest, refusedUnstorableValue, true
	}
	return 0, "", false
}

// isDataException reports a class 22 error about a value, such as a number no
// column or jsonb can hold. 22P02 is decided by the type it names, above, and a
// division by zero (22012) can only be the server's own arithmetic.
func isDataException(code string) bool {
	return strings.HasPrefix(code, "22") && code != "22P02" && code != "22012"
}

// namesMissingRow tells a foreign key violation of the row being written (it
// names a row that is absent) from one of the row being removed (rows still
// point at it). The server words the two differently; a server whose messages
// are translated reports every foreign key violation as one that is in use,
// which is still a client error.
func namesMissingRow(pgErr *pgconn.PgError) bool {
	return strings.Contains(pgErr.Detail, "is not present in table") ||
		strings.HasPrefix(pgErr.Message, "insert or update on table")
}
