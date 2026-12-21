//go:build integration || crash

package stack

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/leonardomso/tick"
)

// Goroutines are the goroutines of one helper: a proxy, a load, a fake worker. Its zero
// value is ready. It is safe for concurrent use, and can be used again after a Wait.
//
// The goroutines are independent, so the connections of a proxy go on when one of them
// panics. Wait raises that panic again: a test whose proxy, load or worker was gone must
// not pass.
type Goroutines struct {
	mu    sync.Mutex
	scope *tick.Scope
	// started only grows, so that several calls of Wait each see every goroutine.
	started []*tick.Task[tick.Result[tick.None]]
}

// Go starts f. The helper stops f, never the group: f gets no context.
//
//nolint:contextcheck,nolintlint // contextcheck reads this itself, so it looks unused: a helper outlives the call that starts it, and ends through its owner
func (g *Goroutines) Go(name string, f func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.scope == nil {
		g.scope = tick.Open(context.Background(), tick.NoLimit)
	}
	g.started = append(g.started, g.scope.Go(name, func(ctx context.Context) (tick.Result[tick.None], error) {
		// Try keeps the panic out of the scope, which would refuse every later goroutine.
		_, err := tick.Try(ctx, name, func(context.Context) (tick.None, error) {
			f()
			return tick.None{}, nil
		})
		return tick.Result[tick.None]{Err: err}, nil
	}))
}

// Wait waits for every goroutine, also for those that another one starts meanwhile, and
// panics if one of them did.
func (g *Goroutines) Wait() {
	var failed error
	for i := 0; ; i++ {
		g.mu.Lock()
		if i == len(g.started) {
			g.mu.Unlock()
			break
		}
		task := g.started[i]
		g.mu.Unlock()
		ended, err := task.Wait()
		failed = errors.Join(failed, ended.Err, err)
	}
	Raise(failed)
}

// Raise panics with err, and with the stack of the goroutine that panicked.
func Raise(err error) {
	if err != nil {
		panic(Describe(err))
	}
}

// Describe is err's text, with the stack of the goroutine that panicked when err is a panic.
func Describe(err error) string {
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		return fmt.Sprintf("%v\n%s", err, p.Stack)
	}
	return err.Error()
}
