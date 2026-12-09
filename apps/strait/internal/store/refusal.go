package store

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Refusal says why the database refused a statement of a request: a value the
// caller sent that the database cannot take, as opposed to a failure of the
// server. The API answers a refusal with a client error and everything else
// with a 500.
type Refusal uint8

// The refusals the API answers with a client error.
const (
	// RefusalNone means no statement of the request was refused.
	RefusalNone Refusal = iota
	// RefusalMalformedID is a value bound to a uuid parameter that is not a UUID.
	RefusalMalformedID
	// RefusalMalformedText is text the database cannot store, such as a NUL byte
	// or a byte sequence that is not UTF-8.
	RefusalMalformedText
	// RefusalDuplicate is a unique violation: a row with the same key exists.
	RefusalDuplicate
	// RefusalMissingReference is an insert or update that names a row that does
	// not exist (a foreign key violation).
	RefusalMissingReference
	// RefusalReferenceInUse is a delete or update of a row that other rows still
	// reference (a foreign key violation).
	RefusalReferenceInUse
)

// Refusals records the first refusal of a request. It travels in the context,
// so the layer that writes the response can answer "conflict" or "invalid"
// where the handler only saw a failed statement and answered 500. The first
// refusal is the one that counts: a violation aborts the transaction, so a later
// statement of the request fails for that reason and names nothing of its own.
type Refusals struct {
	first atomic.Uint32
}

// Reason returns the first refusal recorded, or RefusalNone.
func (r *Refusals) Reason() Refusal {
	return Refusal(r.first.Load())
}

func (r *Refusals) record(reason Refusal) {
	r.first.CompareAndSwap(uint32(RefusalNone), uint32(reason))
}

type refusalsKey struct{}

// RefusalsFromContext returns the record ContextWithRefusals put in ctx, or nil.
func RefusalsFromContext(ctx context.Context) *Refusals {
	refusals, _ := ctx.Value(refusalsKey{}).(*Refusals)
	return refusals
}

// ContextWithRefusals returns a context whose statements report to the returned
// record. The pool needs RefusalTracer for anything to arrive.
func ContextWithRefusals(ctx context.Context) (context.Context, *Refusals) {
	refusals := &Refusals{}
	return context.WithValue(ctx, refusalsKey{}, refusals), refusals
}

// RefusalTracer is the pool tracer that fills in Refusals. It sees every
// statement, including those on a transaction.
type RefusalTracer struct{}

// MalformedIDTracer is the former name of RefusalTracer.
//
// Deprecated: use RefusalTracer.
type MalformedIDTracer = RefusalTracer

var (
	_ pgx.QueryTracer = RefusalTracer{}
	_ pgx.BatchTracer = RefusalTracer{}
)

// TraceQueryStart implements pgx.QueryTracer.
func (RefusalTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

// TraceQueryEnd implements pgx.QueryTracer.
func (RefusalTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	recordRefusal(ctx, data.Err)
}

// TraceBatchStart implements pgx.BatchTracer.
func (RefusalTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

// TraceBatchQuery implements pgx.BatchTracer.
func (RefusalTracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	recordRefusal(ctx, data.Err)
}

// TraceBatchEnd implements pgx.BatchTracer. A value pgx cannot encode fails the
// batch before any of its statements is traced.
func (RefusalTracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchEndData) {
	recordRefusal(ctx, data.Err)
}

func recordRefusal(ctx context.Context, err error) {
	if err == nil {
		return
	}
	refusals := RefusalsFromContext(ctx)
	if refusals == nil {
		return
	}
	if reason := refusalOf(err); reason != RefusalNone {
		refusals.record(reason)
	}
}

// refusalOf classifies a statement error. Only a value the caller sent counts.
// A malformed empty id does not: no caller sends one, so it is a bug on this
// side and stays a server error.
func refusalOf(err error) Refusal {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "22P02":
			if value, ok := strings.CutPrefix(pgErr.Message, "invalid input syntax for type uuid: "); ok && value != `""` {
				return RefusalMalformedID
			}
		case "22021":
			return RefusalMalformedText
		case sqlStateUniqueViolation:
			return RefusalDuplicate
		case sqlStateForeignKeyViolation:
			if namesMissingRow(pgErr) {
				return RefusalMissingReference
			}
			return RefusalReferenceInUse
		}
		return RefusalNone
	}
	// pgx encodes array parameters itself, so a bad element fails before the
	// server sees it. 2950 is uuid and 2951 is uuid[].
	msg := err.Error()
	if (strings.Contains(msg, "(OID 2950)") || strings.Contains(msg, "(OID 2951)")) &&
		!strings.HasSuffix(msg, "cannot parse UUID ") {
		return RefusalMalformedID
	}
	return RefusalNone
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
