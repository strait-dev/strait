//go:build loadtest

package loadtest

import (
	"context"

	"github.com/leonardomso/tick"
)

// runLoad calls start and waits for every goroutine that it starts. The context of start ends
// with ctx, and with the first failure.
//
// The end of ctx is how a load stops, so it is no error. A goroutine that fails or panics ends
// the load, and its error comes back: the numbers of a load that lost a goroutine are too good.
func runLoad(ctx context.Context, start func(ctx context.Context, g *tick.Group) error) error {
	load, end := context.WithCancel(ctx)
	defer end()
	_, err := tick.Run(context.WithoutCancel(ctx), tick.NoLimit, func(group context.Context, g *tick.Group) (tick.None, error) {
		context.AfterFunc(group, end)
		return tick.None{}, start(load, g)
	})
	return err
}

// task is the form that tick wants for a goroutine without a result.
func task(f func()) func(context.Context) (tick.None, error) {
	return func(context.Context) (tick.None, error) {
		f()
		return tick.None{}, nil
	}
}
