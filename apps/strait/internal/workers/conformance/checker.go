package conformance

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"strait/internal/workers/protocol"
)

// DivergenceError is the first point at which a session left its script.
type DivergenceError struct {
	// Step is the number of the step the session had reached, counted from 1.
	Step int
	// Want is the message of that step.
	Want string
	// Got is what happened in its place, or which field of the message differs.
	Got string
	// Before are the messages that came before it.
	Before []string
}

func (d *DivergenceError) Error() string {
	return fmt.Sprintf("step %d: want %s, got %s (before it: %s)", d.Step, d.Want, d.Got, strings.Join(d.Before, ", "))
}

// checker follows one session through its script. The two directions of a stream report
// to it from a goroutine each.
type checker struct {
	mu    sync.Mutex
	steps []Step
	// at is the index of the step that comes next.
	at int
	// stream is the number of the newest stream, counted from 1. What an older one still carries is not
	// part of the session.
	stream int
	// state is where the current stream is in the state table of the protocol.
	state protocol.StreamState
	// begun says that the worker has sent its first message on the current stream.
	begun bool
	vars  bindings
	seen  []string
	// transcript are the messages taken, with their fields.
	transcript []Step
	// record follows a stream without a script: each message is held only against the state table.
	record   bool
	diverged *DivergenceError
	// changed is closed and replaced on every change.
	changed chan struct{}
}

func newChecker(steps []Step, vars bindings) *checker {
	return &checker{steps: steps, vars: vars, changed: make(chan struct{})}
}

// opened takes the start of a stream and returns its number. Every stream after the first is a step.
func (c *checker) opened() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stream++
	c.state, c.begun = protocol.StateConnecting, false
	if c.stream > 1 {
		c.take(Step{From: SideWorker, Kind: kindReconnect}, nil)
	}
	return c.stream
}

// message takes one message of a stream. It is called before the message is passed on,
// so nothing the message causes is seen before it.
func (c *checker) message(stream int, from Side, msg proto.Message) {
	kind, fields, err := fieldsOf(msg)
	if err == nil && from == SideWorker {
		err = unknownField("", msg.ProtoReflect())
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if stream != c.stream {
		return
	}
	if err == nil {
		err = c.enter(from, kind)
	}
	c.take(Step{From: from, Kind: kind, Fields: fields}, err)
}

// enter holds a message against the state table of the protocol, and takes the state it brings the
// stream to.
func (c *checker) enter(from Side, kind string) error {
	if from == SideWorker {
		state := c.state
		if c.begun && state == protocol.StateConnecting {
			// The gateway reads it once the stream is registered.
			state = protocol.StateRegistered
		}
		c.begun = true
		switch action := protocol.OnWorkerMessage(state, kind); action {
		case protocol.ActionHandle, protocol.ActionIgnore:
			return nil
		case protocol.ActionRefuse, protocol.ActionClose, protocol.ActionUnread:
			return fmt.Errorf("the protocol says %s for it while the stream is %s", action, state)
		}
	}
	next, allowed := protocol.OnServerMessage(c.state, kind)
	if !allowed {
		return fmt.Errorf("the server may not send it while the stream is %s", c.state)
	}
	c.state = next
	return nil
}

// closed takes the end of the worker's side of a stream.
func (c *checker) closed(stream int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if stream == c.stream {
		c.take(Step{From: SideWorker, Kind: kindClose}, nil)
	}
}

// ended takes the end of a whole stream, which no script expects before its last step.
func (c *checker) ended(stream int, by string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if stream == c.stream && c.at < len(c.steps) {
		c.diverge(fmt.Sprintf("the end of the stream from the %s: %s", by, status.Code(err)))
	}
}

func (c *checker) take(got Step, invalid error) {
	if c.diverged != nil {
		return
	}
	if c.record {
		if invalid != nil {
			c.diverge(got.String() + " where " + invalid.Error())
			return
		}
		c.seen, c.transcript = append(c.seen, got.String()), append(c.transcript, got)
		c.notify()
		return
	}
	want, repeated := c.expected(got)
	switch {
	case want == nil:
		c.diverge(got.String())
		return
	case invalid != nil:
		c.diverge(got.String() + " where " + invalid.Error())
		return
	}
	// A worker may send nothing the script does not name. A newer server may, and a
	// worker has to ignore it.
	if err := c.vars.match(got.Kind, want.Fields, got.Fields, got.From == SideWorker); err != nil {
		c.diverge(got.String() + " where " + err.Error())
		return
	}
	if !repeated {
		c.at++
	}
	c.seen, c.transcript = append(c.seen, got.String()), append(c.transcript, got)
	c.notify()
}

// expected returns the step a message belongs to: the next one, or a repeated one, which
// may come at any time after the first step.
func (c *checker) expected(got Step) (want *Step, repeated bool) {
	if c.at < len(c.steps) && c.steps[c.at].From == got.From && c.steps[c.at].Kind == got.Kind {
		return &c.steps[c.at], false
	}
	if c.at == 0 {
		return nil, false
	}
	for i := range c.steps {
		if c.steps[i].Repeats && c.steps[i].From == got.From && c.steps[i].Kind == got.Kind {
			return &c.steps[i], true
		}
	}
	return nil, false
}

func (c *checker) diverge(got string) {
	if c.diverged != nil {
		return
	}
	want := "nothing more"
	if c.at < len(c.steps) {
		want = c.steps[c.at].String()
	}
	c.diverged = &DivergenceError{Step: c.at + 1, Want: want, Got: got, Before: slices.Clone(c.seen)}
	c.notify()
}

func (c *checker) notify() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// wait returns once the session has reached the step with this index, or with its
// divergence. A step that takes longer than timeout is one.
func (c *checker) wait(ctx context.Context, step int, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	last := -1
	for {
		c.mu.Lock()
		at, diverged, changed := c.at, c.diverged, c.changed
		c.mu.Unlock()
		if diverged != nil {
			return diverged
		}
		if at >= step {
			return nil
		}
		if at != last {
			last = at
			timer.Reset(timeout)
		}
		select {
		case <-changed:
		case <-timer.C:
			c.mu.Lock()
			if c.at == at {
				c.diverge("nothing within " + timeout.String())
			}
			c.mu.Unlock()
		case <-ctx.Done():
			return fmt.Errorf("step %d, %s: %w", at+1, c.steps[at], ctx.Err())
		}
	}
}

// bound returns a copy of the values of the placeholders.
func (c *checker) bound() bindings {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.vars)
}

func (c *checker) messages() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.seen)
}

// reached is wait for a handler: it returns at the step, at a divergence or after timeout,
// and a wait that took too long is not a divergence.
func (c *checker) reached(ctx context.Context, step int, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		c.mu.Lock()
		done, changed := c.at >= step || c.diverged != nil, c.changed
		c.mu.Unlock()
		if done {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}
