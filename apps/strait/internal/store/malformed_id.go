package store

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// MalformedIDs records whether a statement was refused because a value bound to
// a uuid parameter was not a UUID. It travels in a context, so the layer that
// took the value from a caller can answer "invalid" instead of "server error".
type MalformedIDs struct {
	seen atomic.Bool
}

// Seen reports whether any statement run with the context was refused.
func (m *MalformedIDs) Seen() bool {
	return m.seen.Load()
}

type malformedIDsKey struct{}

// ContextWithMalformedIDs returns a context whose statements report to the
// returned record. The pool needs MalformedIDTracer for anything to arrive.
func ContextWithMalformedIDs(ctx context.Context) (context.Context, *MalformedIDs) {
	ids := &MalformedIDs{}
	return context.WithValue(ctx, malformedIDsKey{}, ids), ids
}

// MalformedIDTracer is the pool tracer that fills in MalformedIDs. It sees every
// statement, including those on a transaction.
type MalformedIDTracer struct{}

var (
	_ pgx.QueryTracer = MalformedIDTracer{}
	_ pgx.BatchTracer = MalformedIDTracer{}
)

// TraceQueryStart implements pgx.QueryTracer.
func (MalformedIDTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

// TraceQueryEnd implements pgx.QueryTracer.
func (MalformedIDTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	recordMalformedID(ctx, data.Err)
}

// TraceBatchStart implements pgx.BatchTracer.
func (MalformedIDTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

// TraceBatchQuery implements pgx.BatchTracer.
func (MalformedIDTracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	recordMalformedID(ctx, data.Err)
}

// TraceBatchEnd implements pgx.BatchTracer. A value pgx cannot encode fails the
// batch before any of its statements is traced.
func (MalformedIDTracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchEndData) {
	recordMalformedID(ctx, data.Err)
}

func recordMalformedID(ctx context.Context, err error) {
	if err == nil {
		return
	}
	ids, ok := ctx.Value(malformedIDsKey{}).(*MalformedIDs)
	if ok && isMalformedID(err) {
		ids.seen.Store(true)
	}
}

// isMalformedID reports whether err is a refused non-UUID value. An empty value
// does not count: no caller sends an empty id, so it is a bug on this side and
// stays a server error.
func isMalformedID(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		value, ok := strings.CutPrefix(pgErr.Message, "invalid input syntax for type uuid: ")
		return ok && pgErr.Code == "22P02" && value != `""`
	}
	// pgx encodes array parameters itself, so a bad element fails before the
	// server sees it. 2950 is uuid and 2951 is uuid[].
	msg := err.Error()
	return (strings.Contains(msg, "(OID 2950)") || strings.Contains(msg, "(OID 2951)")) &&
		!strings.HasSuffix(msg, "cannot parse UUID ")
}
