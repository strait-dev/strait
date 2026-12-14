// Package tasks runs the goroutines of a test on tick. A task that panics or leaves its
// goroutine fails the test that started it, by name, and not the whole test binary.
//
// It imports only tick, so any package can use it without an import cycle.
package tasks

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/leonardomso/tick"
)

// Group starts goroutines and waits for them. Make it with New or Limit. It is safe for
// concurrent use, and it can be used again after a Wait.
type Group struct {
	tb    testing.TB
	scope *tick.Scope

	mu      sync.Mutex
	started int
	open    []*tick.Task[tick.None]
}

// New returns a group without a limit on the tasks that run at the same time.
func New(tb testing.TB) *Group {
	tb.Helper()
	return Limit(tb, int(tick.NoLimit))
}

// Limit returns a group that runs at most n tasks at the same time. Go waits for a free place.
func Limit(tb testing.TB, n int) *Group {
	tb.Helper()
	// The group outlives the context of the test: a cleanup may wait for the tasks it stopped.
	g := &Group{tb: tb, scope: tick.Open(context.Background(), tick.Limit(n))}
	tb.Cleanup(g.end)
	return g
}

// Go starts f. The code under test stops f, the group never does.
func (g *Group) Go(f func()) {
	g.mu.Lock()
	g.started++
	name := fmt.Sprintf("task %d", g.started)
	g.mu.Unlock()

	task := g.scope.Go(name, func(context.Context) (tick.None, error) {
		f()
		return tick.None{}, nil
	})

	g.mu.Lock()
	g.open = append(g.open, task)
	g.mu.Unlock()
}

// Wait waits until every task has ended, also those that a task started. It fails the test
// for each one that panicked.
func (g *Group) Wait() {
	g.tb.Helper()
	for {
		g.mu.Lock()
		open := g.open
		g.open = nil
		g.mu.Unlock()
		if len(open) == 0 {
			return
		}
		for _, task := range open {
			if _, err := task.Wait(); err != nil {
				g.tb.Errorf("a goroutine of the test failed: %v", describe(err))
			}
		}
	}
}

// end reports the panic of a task that nobody waited for. It waits for no task: a test may
// leave one behind on purpose, and a leak check finds those it must not.
func (g *Group) end() {
	g.mu.Lock()
	waited := len(g.open) == 0
	g.mu.Unlock()
	if waited {
		return
	}
	now, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.scope.Drain(now); err != nil {
		if _, panicked := errors.AsType[*tick.PanicError](err); panicked {
			g.tb.Errorf("a goroutine that the test did not wait for failed: %v", describe(err))
		}
	}
}

// describe adds the stack of a panic, which the text of its error leaves out.
func describe(err error) string {
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		return fmt.Sprintf("%v\n%s", err, p.Stack)
	}
	return err.Error()
}
