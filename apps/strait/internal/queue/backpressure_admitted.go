package queue

import (
	"context"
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
