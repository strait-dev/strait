package scheduler

import (
	"context"
	"errors"
	"fmt"

	"github.com/leonardomso/tick"
)

// fanOut calls f for each index below n, at most limit at a time, and waits for all of them.
// Every index is tried, also after ctx ended: f sees the end of ctx and settles its item. A
// panic stops none of the other calls. fanOut raises it again when they are done, so that it
// counts against the restart policy of the component.
func fanOut(ctx context.Context, limit int, name string, n int, f func(ctx context.Context, i int)) {
	panics := make([]error, n)
	err := tick.ForEachIndex(context.WithoutCancel(ctx), tick.Limit(limit), name, n, func(_ context.Context, i int) error {
		_, panics[i] = tick.Try(ctx, name, func(ctx context.Context) (tick.None, error) {
			f(ctx, i)
			return tick.None{}, nil
		})
		return nil
	})
	raise(errors.Join(errors.Join(panics...), err))
}

// raise panics if a task panicked or left its goroutine, with the stack of that task, which the
// supervisor of the component cannot see.
func raise(err error) {
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		panic(fmt.Errorf("%w\n%s", err, p.Stack))
	}
	if errors.Is(err, tick.ErrGoexit) {
		panic(err)
	}
}
