package workers

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

const (
	// groupCommitMax keeps one statement, and the locks it holds, small.
	groupCommitMax = 128
	// groupCommitTimeout bounds a statement that no caller's context can end.
	groupCommitTimeout = 30 * time.Second
)

// errGroupNotDone answers the callers of a batch whose statement did not return.
var errGroupNotDone = errors.New("batch was not carried out")

// groupCommit turns the calls that arrive together into one statement. One statement is under way
// at a time: a call that finds none goes at once, and the calls that arrive while one is under way
// share the next. No call waits for company, only for the statement ahead of it. It owns no
// goroutine: the first caller of a batch runs its statement.
type groupCommit[In, Out any] struct {
	// do carries out a batch and answers each item, in order.
	do func(ctx context.Context, items []In) ([]Out, error)

	mu      sync.Mutex
	running bool
	waiting []*group[In, Out] // in the order they run; only the last takes callers
}

type group[In, Out any] struct {
	items []In
	// turn is closed when the statement ahead of the batch is done, done when answers and err
	// are final.
	turn, done chan struct{}
	answers    []Out
	err        error
}

// add carries out item with the batch it joins. A caller whose context ends before it joins one
// does nothing, and after that its item is carried out whatever happens to the context. An error
// is the batch's and says nothing about the item.
func (g *groupCommit[In, Out]) add(ctx context.Context, item In) (Out, error) {
	var none Out
	if err := ctx.Err(); err != nil {
		return none, err
	}
	batch, index := g.join(item)
	if index == 0 {
		g.run(ctx, batch)
	}
	<-batch.done
	if batch.err != nil {
		return none, batch.err
	}
	return batch.answers[index], nil
}

func (g *groupCommit[In, Out]) join(item In) (batch *group[In, Out], index int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if n := len(g.waiting); n > 0 && len(g.waiting[n-1].items) < groupCommitMax {
		batch = g.waiting[n-1]
		batch.items = append(batch.items, item)
		return batch, len(batch.items) - 1
	}
	batch = &group[In, Out]{items: []In{item}, turn: make(chan struct{}), done: make(chan struct{}), err: errGroupNotDone}
	if g.running {
		g.waiting = append(g.waiting, batch)
	} else {
		g.running = true
		close(batch.turn)
	}
	return batch, 0
}

func (g *groupCommit[In, Out]) run(ctx context.Context, batch *group[In, Out]) {
	<-batch.turn
	// The next batch has its turn, and the callers of this one their answer, even after a panic.
	defer close(batch.done)
	defer g.next()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), groupCommitTimeout)
	defer cancel()
	answers, err := g.do(ctx, batch.items)
	if err == nil && len(answers) != len(batch.items) {
		err = errGroupNotDone
	}
	batch.answers, batch.err = answers, err
}

// next gives the turn to the batch that has waited longest, which then takes no more callers.
func (g *groupCommit[In, Out]) next() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.waiting) == 0 {
		g.running = false
		return
	}
	batch := g.waiting[0]
	g.waiting = slices.Delete(g.waiting, 0, 1)
	close(batch.turn)
}
