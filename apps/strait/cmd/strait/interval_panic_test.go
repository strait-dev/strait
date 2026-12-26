package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A pass of a background loop that panics ends that pass. The next one runs, and the
// process goes on: one bad row must not stop the server each time it is read.
func TestEveryInterval_APanicEndsOnePass_USE212(t *testing.T) {
	t.Parallel()

	passes := 0
	err := runServices(t.Context(), func(g *serviceGroup) error {
		g.Go("loop", func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			return everyInterval(ctx, "loop", time.Millisecond, func() {
				passes++
				if passes == 1 {
					panic("a bad row")
				}
				cancel()
			})
		})
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, 2, passes)
}
