package usage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// slotCallMax bounds the reservations and returns one call carries.
const slotCallMax = slotsPerScript

// errSlotsNotAsked answers for a call that ended without an answer of any kind.
var errSlotsNotAsked = errors.New("the reservations were not carried out")

// slotLine turns the reservations, and the returns, that wait at the same moment into one call to
// Redis. A storm of connects would otherwise ask for a connection of the Redis pool per stream and
// time out in front of a Redis that is idle.
//
// One call is under way at a time. A slot that finds none goes at once, and those that come while one
// is under way share the next, so nobody waits for company. The projects take turns for the places of
// a call, which keeps the storm of one project out of the way of the others. The line owns no
// goroutine: a caller that waits carries out the call it is in.
//
// When Redis does not answer a call, everyone who was in line when it began is refused with it. Nobody
// waits longer than two calls for a Redis that is away.
type slotLine struct {
	carry func(ctx context.Context, slots []*slot)

	mu      sync.Mutex
	running bool
	// joined numbers the slots in the order they came.
	joined uint64
	// turns holds the projects with slots in line, the next one to be served first.
	turns  []string
	queues map[string][]*slot
}

// slot is one stream's place in both sets, being taken or given back.
type slot struct {
	sets    slotSets
	project *gatewayProject
	id      string
	lease   time.Duration
	// giveBack is true for a place that is returned.
	giveBack bool

	// The fields below are guarded by slotLine.mu until done is closed.
	number uint64
	// left is true when nobody waits for the answer.
	left bool
	// lead gets the call this slot's caller has to carry out.
	lead chan slotCall
	done chan struct{}

	// The call writes these before done is closed.
	request *slotRequest
	counts  slotCounts
	err     error
}

// slotCall is the slots of one call to Redis.
type slotCall struct {
	slots []*slot
	// joined is the number of the last slot that was in line when the call began.
	joined uint64
}

func newSlotLine(carry func(ctx context.Context, slots []*slot)) *slotLine {
	return &slotLine{carry: carry, queues: make(map[string][]*slot)}
}

// wait puts s in line and returns once it is answered, or with the error of ctx when that ends first.
// A place taken after its caller left is given back by the next call, never before the answer: a
// return could overtake the reservation and leave the place taken (specs/streamquota).
func (l *slotLine) wait(ctx context.Context, s *slot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.lead, s.done, s.err = make(chan slotCall, 1), make(chan struct{}), errSlotsNotAsked
	if call, first := l.join(s); first {
		l.run(ctx, call)
	}
	select {
	case <-s.done:
	case call := <-s.lead:
		l.run(ctx, call)
	case <-ctx.Done():
		if l.leave(s) {
			return ctx.Err()
		}
		select {
		case call := <-s.lead:
			// Others wait for the call this caller was given.
			l.run(ctx, call)
		default:
		}
	}
	<-s.done
	return s.err
}

// join adds s to the line. With no call under way it returns the call that s leads.
func (l *slotLine) join(s *slot) (call slotCall, first bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.push(s)
	if l.running {
		return slotCall{}, false
	}
	l.running = true
	return l.next(), true
}

func (l *slotLine) push(s *slot) {
	l.joined++
	s.number = l.joined
	if len(l.queues[s.sets.projectID]) == 0 {
		l.turns = append(l.turns, s.sets.projectID)
	}
	l.queues[s.sets.projectID] = append(l.queues[s.sets.projectID], s)
}

// next takes the slots of the next call out of the line, one of each project in turn.
func (l *slotLine) next() slotCall {
	call := slotCall{joined: l.joined}
	for len(call.slots) < slotCallMax && len(l.turns) > 0 {
		id := l.turns[0]
		l.turns = l.turns[1:]
		queue := l.queues[id]
		if len(queue) == 0 {
			continue
		}
		s := queue[0]
		if len(queue) == 1 {
			delete(l.queues, id)
		} else {
			l.queues[id] = queue[1:]
			l.turns = append(l.turns, id)
		}
		if s.left && !s.giveBack {
			continue
		}
		call.slots = append(call.slots, s)
	}
	return call
}

// leave notes that nobody waits for s any longer. It is too late for that when s has its answer or a
// call to carry out, and then it returns false.
func (l *slotLine) leave(s *slot) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(s.lead) > 0 {
		return false
	}
	select {
	case <-s.done:
		return false
	default:
		s.left = true
		return true
	}
}

// run carries out call, and the calls after it that nobody who waits can carry out.
func (l *slotLine) run(ctx context.Context, call slotCall) {
	// The call is for everyone in it, whatever happens to the one who carries it out.
	ctx = context.WithoutCancel(ctx)
	for len(call.slots) > 0 {
		l.carryRecovered(ctx, call.slots)
		call = l.settle(call)
	}
}

// carryRecovered keeps a defect in one call from holding up the line for good.
func (l *slotLine) carryRecovered(ctx context.Context, slots []*slot) {
	defer func() {
		if r := recover(); r != nil {
			slog.ErrorContext(ctx, "worker connection reservations panicked", "streams", len(slots), "panic", r, "stack", string(debug.Stack()))
			for _, s := range slots {
				s.err = fmt.Errorf("worker connection reservations panicked: %v", r)
			}
		}
	}()
	l.carry(ctx, slots)
}

// settle answers the slots of call and starts the next one. It returns that call when the caller has
// to carry it out, and an empty one when somebody else does or the line is empty.
func (l *slotLine) settle(call slotCall) slotCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range call.slots {
		close(s.done)
		if s.left {
			l.returnLocked(s)
		}
	}
	if i := slices.IndexFunc(call.slots, func(s *slot) bool { return unanswered(s.err) }); i >= 0 {
		l.refuseLocked(call.joined, call.slots[i].err)
	}
	next := l.next()
	if len(next.slots) == 0 {
		l.running = false
		return slotCall{}
	}
	for _, s := range next.slots {
		if !s.left {
			s.lead <- next
			return slotCall{}
		}
	}
	return next
}

// returnLocked gives back the place of a caller that left before it had the answer.
func (l *slotLine) returnLocked(s *slot) {
	if s.giveBack || s.err != nil || s.request.refusal(s.counts) != nil {
		return
	}
	l.push(&slot{sets: s.sets, id: s.id, giveBack: true, left: true, done: make(chan struct{})})
}

// refuseLocked answers everyone who was in line at joined with err.
func (l *slotLine) refuseLocked(joined uint64, err error) {
	turns := l.turns[:0:0]
	for _, id := range l.turns {
		queue := l.queues[id]
		later := make([]*slot, 0, len(queue))
		for _, s := range queue {
			if s.number > joined {
				later = append(later, s)
				continue
			}
			s.err = err
			close(s.done)
		}
		if len(later) == 0 {
			delete(l.queues, id)
			continue
		}
		l.queues[id] = later
		turns = append(turns, id)
	}
	l.turns = turns
}

// unanswered is true for a call Redis did not answer, as opposed to one it answered with an error.
func unanswered(err error) bool {
	if err == nil {
		return false
	}
	_, replied := errors.AsType[redis.Error](err)
	return !replied
}
