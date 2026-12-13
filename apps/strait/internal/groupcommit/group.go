// Package groupcommit turns the calls that arrive together into one statement.
package groupcommit

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

const (
	// MaxBatch is the most items of one statement. It keeps one statement, and the locks it holds, small.
	MaxBatch = 128
	// doTimeout bounds a statement that no caller's context can end.
	doTimeout = 30 * time.Second
)

// errNotDone answers the callers of a batch whose statement did not return.
var errNotDone = errors.New("batch was not carried out")

// Group turns the calls that arrive together into one statement. One statement is under way
// at a time: a call that finds none goes at once, and the calls that arrive while one is under way
// share the next. No call waits for company, only for the statement ahead of it. It owns no
// goroutine: the first caller of a batch runs its statement. New returns one.
type Group[In, Out any] struct {
	do func(ctx context.Context, items []In) ([]Out, error)

	mu      sync.Mutex
	running bool
	waiting []*batch[In, Out] // in the order they run; only the last takes callers
}

// New returns a Group whose batches do carries out. do answers each item, in order.
func New[In, Out any](do func(ctx context.Context, items []In) ([]Out, error)) *Group[In, Out] {
	return &Group[In, Out]{do: do}
}

type batch[In, Out any] struct {
	items []In
	// turn is closed when the statement ahead of the batch is done, done when answers and err
	// are final.
	turn, done chan struct{}
	answers    []Out
	err        error
}

// Add carries out item with the batch it joins. A caller whose context ends before it joins one
// does nothing, and after that its item is carried out whatever happens to the context. An error
// is the batch's and says nothing about the item.
func (g *Group[In, Out]) Add(ctx context.Context, item In) (Out, error) {
	var none Out
	if err := ctx.Err(); err != nil {
		return none, err
	}
	b, index := g.join(item)
	if index == 0 {
		g.run(ctx, b)
	}
	<-b.done
	if b.err != nil {
		return none, b.err
	}
	return b.answers[index], nil
}

// Waiting returns how many items wait for the statement under way. Tests hold a statement until a
// batch has formed behind it.
func (g *Group[In, Out]) Waiting() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := 0
	for _, b := range g.waiting {
		n += len(b.items)
	}
	return n
}

func (g *Group[In, Out]) join(item In) (b *batch[In, Out], index int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if n := len(g.waiting); n > 0 && len(g.waiting[n-1].items) < MaxBatch {
		b = g.waiting[n-1]
		b.items = append(b.items, item)
		return b, len(b.items) - 1
	}
	b = &batch[In, Out]{items: []In{item}, turn: make(chan struct{}), done: make(chan struct{}), err: errNotDone}
	if g.running {
		g.waiting = append(g.waiting, b)
	} else {
		g.running = true
		close(b.turn)
	}
	return b, 0
}

func (g *Group[In, Out]) run(ctx context.Context, b *batch[In, Out]) {
	<-b.turn
	// The next batch has its turn, and the callers of this one their answer, even after a panic.
	defer close(b.done)
	defer g.next()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), doTimeout)
	defer cancel()
	answers, err := g.do(ctx, b.items)
	if err == nil && len(answers) != len(b.items) {
		err = errNotDone
	}
	b.answers, b.err = answers, err
}

// next gives the turn to the batch that has waited longest, which then takes no more callers.
func (g *Group[In, Out]) next() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.waiting) == 0 {
		g.running = false
		return
	}
	b := g.waiting[0]
	g.waiting = slices.Delete(g.waiting, 0, 1)
	close(b.turn)
}
