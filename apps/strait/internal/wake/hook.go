package wake

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// owedKey holds, on a connection, the channels its open transaction owes a wake.
// A connection is used by one goroutine at a time, so the value needs no lock.
const owedKey = "strait.wake"

// record notes the wake the connection's transaction owes.
func record(conn *pgconn.PgConn, channel string) {
	owed, _ := conn.CustomData()[owedKey].(channels)
	conn.CustomData()[owedKey] = owed | bitOf(channel)
}

// hook watches a pool's statements for the end of a transaction that owes a
// wake. It sees every statement, a commit included, so no writer has to ask.
type hook struct{ waker *Waker }

var (
	_ pgx.QueryTracer    = hook{}
	_ pgx.BatchTracer    = hook{}
	_ pgx.CopyFromTracer = hook{}
)

// TraceQueryStart implements pgx.QueryTracer.
func (hook) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

// TraceQueryEnd implements pgx.QueryTracer.
func (h hook) TraceQueryEnd(_ context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	h.settle(conn, data.Err, data.CommandTag) //nolint:contextcheck // pgx tracer hooks settle a commit that already happened
}

// TraceBatchStart implements pgx.BatchTracer.
func (hook) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

// TraceBatchQuery implements pgx.BatchTracer.
func (hook) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

// TraceBatchEnd implements pgx.BatchTracer.
func (h hook) TraceBatchEnd(_ context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	h.settle(conn, data.Err, pgconn.CommandTag{}) //nolint:contextcheck // pgx tracer hooks settle a commit that already happened
}

// TraceCopyFromStart implements pgx.CopyFromTracer.
func (hook) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	return ctx
}

// TraceCopyFromEnd implements pgx.CopyFromTracer.
func (h hook) TraceCopyFromEnd(_ context.Context, conn *pgx.Conn, data pgx.TraceCopyFromEndData) {
	h.settle(conn, data.Err, data.CommandTag) //nolint:contextcheck // pgx tracer hooks settle a commit that already happened
}

// settle runs when a statement has ended. While a transaction is open it keeps
// what it owes, whatever the statement did: a savepoint may undo a failure, so
// only the end of the transaction decides. A transaction that rolled back, or
// whose commit failed, owes nothing.
func (h hook) settle(conn *pgx.Conn, err error, tag pgconn.CommandTag) {
	pg := conn.PgConn()
	owed, ok := pg.CustomData()[owedKey].(channels)
	if !ok || pg.TxStatus() != 'I' {
		return
	}
	delete(pg.CustomData(), owedKey)
	if err != nil || tag.String() == "ROLLBACK" {
		return
	}
	h.waker.owe(owed)
}
