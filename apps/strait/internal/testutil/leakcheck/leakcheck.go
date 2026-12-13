// Package leakcheck holds the goroutine-leak options shared by the TestMain of
// every package that starts goroutines. It imports nothing but goleak, so any
// package can use it without an import cycle.
package leakcheck

import (
	"fmt"
	"os"

	"go.uber.org/goleak"
)

// Options returns the goleak options for a package's TestMain. They ignore the
// goroutines that third-party libraries start and keep for the life of the
// process: the testcontainers reaper, the pgx pool health check, and the otter
// cache workers. A goroutine of this repository that outlives a test is not
// ignored.
func Options(extra ...goleak.Option) []goleak.Option {
	opts := make([]goleak.Option, 0, 6+len(extra))
	opts = append(opts,
		goleak.IgnoreTopFunction("github.com/testcontainers/testcontainers-go.(*Reaper).connect.func1"),
		goleak.IgnoreTopFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).backgroundHealthCheck"),
		goleak.IgnoreTopFunction("github.com/maypok86/otter/internal/unixtime.startTimer.func1"),
		goleak.IgnoreAnyFunction("github.com/maypok86/otter/internal/queue.(*Growable[...]).Pop"),
		goleak.IgnoreAnyFunction("github.com/maypok86/otter/internal/core.(*Cache[...]).process"),
		goleak.IgnoreTopFunction("internal/poll.runtime_pollWait"),
	)
	return append(opts, extra...)
}

// Verify is for a TestMain that already runs setup and cleanup around m.Run:
// pass it the exit code and exit with what it returns. A run that passed fails
// when a goroutine of the package is still alive after cleanup.
func Verify(code int, extra ...goleak.Option) int {
	if code != 0 {
		return code
	}
	if err := goleak.Find(Options(extra...)...); err != nil {
		fmt.Fprintf(os.Stderr, "goroutine leak after the package's tests: %v\n", err)
		return 1
	}
	return 0
}
