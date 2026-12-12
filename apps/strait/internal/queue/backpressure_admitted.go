package queue

import (
	"context"
	"log/slog"
	"sync/atomic"
)

// admittedKey carries the tokens a request took from its project's bucket
// before it began its transaction.
type admittedKey struct{}

type admittedTokens struct {
	projectID string
	left      atomic.Int64
}

// WithAdmittedEnqueue marks ctx as belonging to a request that took n tokens from
// projectID's bucket already. The enqueues of the request spend those tokens
// before they ask the bucket for more.
//
// A request takes its tokens before it begins its transaction, so the bucket row
// is locked for the statement that takes them and not until the request commits,
// and so the request holds one connection at a time. A token the request does
// not spend, because it ended before it enqueued, is not given back: admission
// is stricter, never looser.
func WithAdmittedEnqueue(ctx context.Context, projectID string, n int) context.Context {
	if projectID == "" || n <= 0 {
		return ctx
	}
	tokens := &admittedTokens{projectID: projectID}
	tokens.left.Store(int64(n))
	return context.WithValue(ctx, admittedKey{}, tokens)
}

// spendAdmitted uses one token the request took in advance for projectID.
func spendAdmitted(ctx context.Context, projectID string) bool {
	tokens, ok := ctx.Value(admittedKey{}).(*admittedTokens)
	if !ok || tokens.projectID != projectID {
		return false
	}
	for {
		left := tokens.left.Load()
		if left <= 0 {
			return false
		}
		if tokens.left.CompareAndSwap(left, left-1) {
			return true
		}
	}
}

// spendAdmittedN uses n tokens the request took in advance for projectID, or none when it has
// fewer.
func spendAdmittedN(ctx context.Context, projectID string, n int) bool {
	tokens, ok := ctx.Value(admittedKey{}).(*admittedTokens)
	if !ok || tokens.projectID != projectID {
		return false
	}
	for {
		left := tokens.left.Load()
		if left < int64(n) {
			return false
		}
		if tokens.left.CompareAndSwap(left, left-int64(n)) {
			return true
		}
	}
}

// AdmitEnqueue takes one token from the project's bucket on its own, outside
// any transaction of the caller, and returns *ThrottledError when the bucket is
// empty. It spends a lease token when the process holds one, which asks the
// database for nothing. The caller passes the context it begins its transaction
// from to WithAdmittedEnqueue after this succeeds.
func (q *PgQueQueue) AdmitEnqueue(ctx context.Context, projectID string) error {
	if q == nil || q.runWriter == nil || q.runWriter.backpressure == nil {
		return nil
	}
	return q.runWriter.backpressure.TryConsume(ctx, projectID)
}

// EnqueueReservation holds the tokens a request took for many runs before it began its
// transaction. A nil reservation holds none.
type EnqueueReservation struct {
	backpressure *Backpressure
	tokens       *admittedTokens
	taken        int
}

// ReserveEnqueues takes n tokens for a request that may enqueue up to n runs, outside any
// transaction of the caller, so the bucket row is locked for that statement and not until the
// request commits. The tokens come from the process lease when it holds all of them.
//
// It refuses nothing. A bucket that cannot give n returns nil, and the request, which may create
// fewer runs than n, asks the bucket for what it creates. The caller ends the reservation with
// Release once its transaction ended.
func (q *PgQueQueue) ReserveEnqueues(ctx context.Context, projectID string, n int) *EnqueueReservation {
	if q == nil || q.runWriter == nil {
		return nil
	}
	b := q.runWriter.backpressure
	if !b.admits(projectID, n, q.db) {
		return nil
	}
	if !b.takeLocalLeaseN(projectID, n) && b.tryConsumeNOnDB(ctx, b.db, projectID, n) != nil {
		return nil
	}
	tokens := &admittedTokens{projectID: projectID}
	tokens.left.Store(int64(n))
	return &EnqueueReservation{backpressure: b, tokens: tokens, taken: n}
}

// Context marks ctx so that the enqueues of the request spend the reservation.
func (r *EnqueueReservation) Context(ctx context.Context) context.Context {
	if r == nil {
		return ctx
	}
	return context.WithValue(ctx, admittedKey{}, r.tokens)
}

// Release gives the tokens no run used back to the bucket. rolledBack says that the transaction
// of the request is known to have stored nothing, which frees the spent tokens too; a commit whose
// outcome is unknown is not a rollback. A release that fails loses the tokens: the project is
// admitted less, never more. Only the first call counts.
func (r *EnqueueReservation) Release(ctx context.Context, rolledBack bool) {
	if r == nil {
		return
	}
	// Taking the rest first leaves nothing for an enqueue that outlived the request.
	unused := r.tokens.left.Swap(0)
	if rolledBack {
		unused = int64(r.taken)
	}
	r.taken = 0
	if unused > 0 {
		r.backpressure.giveBack(ctx, r.tokens.projectID, int(unused))
	}
}

// giveBack returns tokens to the bucket row, which never holds more than its maximum.
func (b *Backpressure) giveBack(ctx context.Context, projectID string, n int) {
	if _, err := b.db.Exec(ctx, `
		UPDATE project_rate_limits
		SET tokens = LEAST(max_tokens, tokens + $2::int), updated_at = NOW()
		WHERE project_id = $1::uuid`, projectID, n); err != nil {
		slog.WarnContext(ctx, "enqueue tokens not given back", "tokens", n, "error", err)
	}
}
