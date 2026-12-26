//go:build loadtest

package loadtest

import (
	"fmt"
	"syscall"
	"time"
)

// ConnectRamp spreads the connects of a fleet evenly: worker i connects i/Workers of the way through
// Over. The index is the one in the whole fleet, so client processes that take every nth worker
// add up to the same even ramp.
type ConnectRamp struct {
	Workers int
	Over    time.Duration
}

// At is when the index-th worker connects, counted from the start of the ramp.
func (r ConnectRamp) At(index int) time.Duration {
	if r.Workers <= 1 || r.Over <= 0 || index <= 0 {
		return 0
	}
	return time.Duration(float64(r.Over) * float64(min(index, r.Workers)) / float64(r.Workers))
}

// RaiseFileLimit makes sure this process, and the processes it starts, may hold need open files: a
// connection is one at each end. The default soft limit of many systems is 1,024.
func RaiseFileLimit(need uint64) error {
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		return fmt.Errorf("read the open file limit: %w", err)
	}
	if limit.Cur < need {
		limit.Cur = need
	}
	// Only root may raise the hard limit. The call fails for anyone else.
	limit.Max = max(limit.Max, need)
	// The limit is set also when it is high enough: the Go runtime raises its own limit at start
	// and hands the old one to child processes, until the program sets one itself.
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		return fmt.Errorf("raise the open file limit to %d, run `ulimit -n %d` first: %w", need, need, err)
	}
	return nil
}
