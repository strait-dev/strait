package workers

import (
	"context"

	"github.com/leonardomso/tick"
)

// serverLoops owns goroutines of the server that end together. Each one is stopped by the context its
// caller gives it, and not by the scope: one that panics must not stop the others, because open streams
// depend on them until the drain is over.
type serverLoops struct{ scope *tick.Scope }

// newServerLoops takes the context of the process, which carries its tick.Hook. The goroutines also start
// when ctx is over already, because the shutdown is one of them.
func newServerLoops(ctx context.Context) serverLoops {
	return serverLoops{scope: tick.Open(context.WithoutCancel(ctx), tick.NoLimit)}
}

func (l serverLoops) start(name string, f func()) {
	l.scope.Go(name, func(context.Context) (tick.None, error) {
		f()
		return tick.None{}, nil
	})
}

// wait returns once every goroutine has ended, and may be called again. It raises the panic of one that
// panicked: the hook has reported it, and a process that lost a loop must not end as if nothing happened.
func (l serverLoops) wait(ctx context.Context) {
	if err := l.scope.Close(context.WithoutCancel(ctx)); err != nil {
		panic(err)
	}
}
