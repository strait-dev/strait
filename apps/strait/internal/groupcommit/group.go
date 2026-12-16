// Package groupcommit turns the calls that arrive together into one statement.
package groupcommit

import (
	"context"
	"errors"
	"sync"
	"time"
)

const (
	// MaxBatch is the most items of one statement. It keeps one statement, and the locks it holds, small.
	MaxBatch = 128
	// doTimeout bounds a statement that no caller's context can end.
	doTimeout = 30 * time.Second
)

var (
	// ErrBusy answers a call that finds the queue full: nothing was carried out, and the caller sends the item
	// again later.
	ErrBusy = errors.New("groupcommit: too many items wait for a statement")
	// errNotDone answers the callers of a batch whose statement did not return.
	errNotDone = errors.New("batch was not carried out")
)

// Limits shapes the batches of a Group. The zero value is a group with no gap, no limit of bytes, no turns and
// no limit to its queue.
type Limits[In any] struct {
	// Gap is the least time from the start of a statement of more than one item to the start of the next. Saves
	// that arrive meanwhile share the next commit. A statement of one item is never followed by a gap, so a lone
	// call after a quiet moment goes at once.
	Gap time.Duration
	// Size returns the bytes of an item; nil counts every item as 0 bytes.
	Size func(In) int
	// MaxBytes is the most bytes of a statement of more than one item; 0 has no limit. An item larger than it
	// goes alone.
	MaxBytes int
	// Key returns the tenant of an item. A batch takes the waiting items by turns of their keys, so one key cannot
	// fill the statement of another. nil puts every item under one key.
	Key func(In) string
	// MaxQueue and MaxQueueBytes are the most items, and bytes, that may wait for a statement; 0 has no limit.
	// A call over either gets ErrBusy.
	MaxQueue, MaxQueueBytes int
	// MaxKeyQueue and MaxKeyQueueBytes are the most items, and bytes, of one key that may wait; 0 has no limit.
	// A key over its share gets ErrBusy while the queue still has room for the others, so one tenant cannot fill
	// the queue and get every other refused.
	MaxKeyQueue, MaxKeyQueueBytes int
}

// load is what one key has in the queue.
type load struct{ items, bytes int }

// Group turns the calls that arrive together into one statement. One statement is under way at a time: a
// call that finds none leads one at once, and the calls that arrive while one is under way wait in a queue.
// The oldest of them leads the next statement, which takes its items from the queue when it starts. A call
// waits for company only in the gap after a statement of more than one item. It owns no goroutine: the
// leader runs the statement. New and NewLimited return one.
type Group[In, Out any] struct {
	do     func(ctx context.Context, items []In) ([]Out, error)
	limits Limits[In]
	// filled tells a leader in its gap that the queue holds a full statement.
	filled chan struct{}

	mu         sync.Mutex
	running    bool             // a leader forms or runs a statement
	gapping    bool             // the leader waits out the gap
	queue      []*call[In, Out] // the calls that wait for a statement, oldest first
	queueBytes int              // the bytes of queue
	byKey      map[string]load  // the items and bytes of each key in queue, with MaxKeyQueue or MaxKeyQueueBytes
	lastSize   int              // the items of the statement that started last
	lastStart  time.Time        // when it started
}

// New returns a Group whose batches do carries out. do answers each item, in order.
func New[In, Out any](do func(ctx context.Context, items []In) ([]Out, error)) *Group[In, Out] {
	return NewLimited(do, Limits[In]{})
}

// NewLimited returns a Group whose batches do carries out within limits.
func NewLimited[In, Out any](do func(ctx context.Context, items []In) ([]Out, error), limits Limits[In]) *Group[In, Out] {
	return &Group[In, Out]{do: do, limits: limits, filled: make(chan struct{}, 1), byKey: make(map[string]load)}
}

// call is one item and its caller.
type call[In, Out any] struct {
	item In
	size int
	key  string
	// wake is closed when the call leads the next statement (leads) or when out and err are final.
	wake  chan struct{}
	leads bool
	out   Out
	err   error
}

// Add carries out item with the batch it joins. A caller whose context ends before it joins one does
// nothing, and after that its item is carried out whatever happens to the context. ErrBusy says the queue was
// full and nothing was carried out. Any other error is the batch's and says nothing about the item.
func (g *Group[In, Out]) Add(ctx context.Context, item In) (Out, error) {
	var none Out
	if err := ctx.Err(); err != nil {
		return none, err
	}
	c := &call[In, Out]{item: item, wake: make(chan struct{})}
	if g.limits.Size != nil {
		c.size = g.limits.Size(item)
	}
	if g.limits.Key != nil {
		c.key = g.limits.Key(item)
	}
	leads, err := g.join(c)
	if err != nil {
		return none, err
	}
	if !leads {
		<-c.wake
		leads = c.leads
	}
	if leads {
		// The oldest call of the queue leads, and the batch it forms always holds it.
		g.lead(ctx)
	}
	return c.out, c.err
}

// Waiting returns how many items wait for the statement under way. Tests hold a statement until a
// batch has formed behind it.
func (g *Group[In, Out]) Waiting() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.queue)
}

// join puts c in the queue and reports whether it leads the next statement, or refuses it when the queue is full.
func (g *Group[In, Out]) join(c *call[In, Out]) (leads bool, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.running && g.queueFull(c) {
		return false, ErrBusy
	}
	g.queue = append(g.queue, c)
	g.queueBytes += c.size
	if g.shared() {
		l := g.byKey[c.key]
		g.byKey[c.key] = load{items: l.items + 1, bytes: l.bytes + c.size}
	}
	if !g.running {
		g.running = true
		return true, nil
	}
	if g.gapping && g.statementWaits() {
		select {
		case g.filled <- struct{}{}:
		default:
		}
	}
	return false, nil
}

func (g *Group[In, Out]) queueFull(c *call[In, Out]) bool {
	l := &g.limits
	if (l.MaxQueue > 0 && len(g.queue) >= l.MaxQueue) ||
		(l.MaxQueueBytes > 0 && len(g.queue) > 0 && g.queueBytes+c.size > l.MaxQueueBytes) {
		return true
	}
	mine := g.byKey[c.key]
	return (l.MaxKeyQueue > 0 && mine.items >= l.MaxKeyQueue) ||
		(l.MaxKeyQueueBytes > 0 && mine.items > 0 && mine.bytes+c.size > l.MaxKeyQueueBytes)
}

// shared reports whether the queue keeps a share for each key.
func (g *Group[In, Out]) shared() bool {
	return g.limits.MaxKeyQueue > 0 || g.limits.MaxKeyQueueBytes > 0
}

// left takes the calls of batch out of the share of their keys. g.mu is held.
func (g *Group[In, Out]) left(batch []*call[In, Out]) {
	if !g.shared() {
		return
	}
	for _, c := range batch {
		l := g.byKey[c.key]
		if l.items <= 1 {
			delete(g.byKey, c.key)
			continue
		}
		g.byKey[c.key] = load{items: l.items - 1, bytes: l.bytes - c.size}
	}
}

// statementWaits reports whether the queue holds a full statement. g.mu is held.
func (g *Group[In, Out]) statementWaits() bool {
	return len(g.queue) >= MaxBatch || (g.limits.MaxBytes > 0 && g.queueBytes >= g.limits.MaxBytes)
}

// lead waits out the gap, takes a batch from the queue and runs its statement. The next leader has its turn,
// and the callers of the batch their answer, even after a panic.
func (g *Group[In, Out]) lead(ctx context.Context) {
	g.waitGap(ctx)
	batch, items := g.form()
	defer func() {
		g.next()
		// batch[0] is the leader, which reads its answer itself.
		for _, c := range batch[1:] {
			close(c.wake)
		}
	}()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), doTimeout)
	defer cancel()
	answers, err := g.do(ctx, items)
	if err == nil && len(answers) != len(items) {
		err = errNotDone
	}
	for i, c := range batch {
		if err != nil {
			c.err = err
		} else {
			c.out, c.err = answers[i], nil
		}
	}
}

// waitGap holds the leader until Gap has passed since the start of a statement of more than one item. The
// timer, the end of the leader's context, or a queue that holds a full statement ends it: it never waits for
// company that may not come.
func (g *Group[In, Out]) waitGap(ctx context.Context) {
	if g.limits.Gap <= 0 {
		return
	}
	g.mu.Lock()
	var wait time.Duration
	if g.lastSize > 1 {
		wait = time.Until(g.lastStart.Add(g.limits.Gap))
	}
	if wait <= 0 || g.statementWaits() {
		g.mu.Unlock()
		return
	}
	g.gapping = true
	g.mu.Unlock()

	timer := time.NewTimer(wait)
	select {
	case <-timer.C:
	case <-ctx.Done():
	case <-g.filled:
	}
	timer.Stop()

	g.mu.Lock()
	defer g.mu.Unlock()
	g.gapping = false
	select {
	case <-g.filled:
	default:
	}
}

// form takes the batch of the next statement from the queue: the keys take turns in the order of their oldest
// call, and the batch stops at MaxBatch items or before an item that would pass MaxBytes. Its first call is the
// oldest of the queue, which leads it.
func (g *Group[In, Out]) form() (batch []*call[In, Out], items []In) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.queue) <= MaxBatch && (g.limits.MaxBytes <= 0 || g.queueBytes <= g.limits.MaxBytes) {
		// Everything fits: the turns would take every call.
		batch = g.queue
		g.queue, g.queueBytes = nil, 0
	} else {
		batch = g.take()
	}
	g.left(batch)
	if g.limits.Gap > 0 {
		g.lastSize, g.lastStart = len(batch), time.Now()
	}
	items = make([]In, len(batch))
	for i, c := range batch {
		items[i] = c.item
		c.err = errNotDone
	}
	return batch, items
}

// take forms a batch by turns from a queue that does not fit in one. g.mu is held.
func (g *Group[In, Out]) take() []*call[In, Out] {
	taken := make([]bool, len(g.queue))
	batch := make([]*call[In, Out], 0, MaxBatch)
	bytes := 0
	for _, place := range g.turns() {
		c := g.queue[place]
		if len(batch) > 0 && (len(batch) == MaxBatch || (g.limits.MaxBytes > 0 && bytes+c.size > g.limits.MaxBytes)) {
			break
		}
		batch = append(batch, c)
		bytes += c.size
		taken[place] = true
	}
	rest := g.queue[:0]
	for i, c := range g.queue {
		if !taken[i] {
			rest = append(rest, c)
		}
	}
	clear(g.queue[len(rest):])
	g.queue = rest
	g.queueBytes -= bytes
	return batch
}

// turns returns the places of the queue in the order of turns: the keys in the order of their oldest call, the
// first call of each key, then the second of each, and so on. g.mu is held.
func (g *Group[In, Out]) turns() []int {
	byKey := make(map[string][]int)
	var keys []string
	for i, c := range g.queue {
		if _, seen := byKey[c.key]; !seen {
			keys = append(keys, c.key)
		}
		byKey[c.key] = append(byKey[c.key], i)
	}
	order := make([]int, 0, len(g.queue))
	for round := 0; len(order) < len(g.queue); round++ {
		for _, key := range keys {
			if places := byKey[key]; round < len(places) {
				order = append(order, places[round])
			}
		}
	}
	return order
}

// next gives the turn to the oldest call of the queue, which leads the next statement.
func (g *Group[In, Out]) next() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.queue) == 0 {
		g.running = false
		return
	}
	c := g.queue[0]
	c.leads = true
	close(c.wake)
}
