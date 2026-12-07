package dispatch

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"strait/internal/domain"
)

// FakeAnswer is one scripted answer of a FakeTarget.
type FakeAnswer struct {
	Result Result
	Err    error
	// Block makes the call wait until its context ends, as a target that never
	// answers does.
	Block bool
}

// FakeCall is what a FakeTarget received.
type FakeCall struct {
	Payload []byte
	Key     string
	RunID   string
	Attempt int
	// Deadline is the bound the call ran under, zero when it had none.
	Deadline time.Time
	// TraceParent is the trace context carried with the run.
	TraceParent string
	Metadata    map[string]string
}

var _ Target = (*FakeTarget)(nil)

// FakeTarget is the in-memory target other modules test against. It answers
// from a script and records every call. It is safe for concurrent use.
type FakeTarget struct {
	mu     sync.Mutex
	script []FakeAnswer
	calls  []FakeCall
}

// NewFakeTarget returns a target that gives answers in order and repeats the
// last one. With no answers every call succeeds with an empty result.
func NewFakeTarget(answers ...FakeAnswer) *FakeTarget {
	return &FakeTarget{script: slices.Clone(answers)}
}

// Send records the call and gives the next scripted answer.
func (f *FakeTarget) Send(ctx context.Context, payload []byte, opts Options) (Result, error) {
	deadline, _ := ctx.Deadline()

	f.mu.Lock()
	f.calls = append(f.calls, FakeCall{
		Payload:     slices.Clone(payload),
		Key:         opts.Key,
		RunID:       opts.RunID,
		Attempt:     opts.Attempt,
		Deadline:    deadline,
		TraceParent: opts.Metadata[domain.RunMetadataTraceParent],
		Metadata:    maps.Clone(opts.Metadata),
	})
	var answer FakeAnswer
	if len(f.script) > 0 {
		answer = f.script[min(len(f.calls), len(f.script))-1]
	}
	f.mu.Unlock()

	if answer.Block {
		<-ctx.Done()
		return answer.Result, ctx.Err()
	}
	result := answer.Result
	result.Output = slices.Clone(result.Output)
	return result, answer.Err
}

// Calls returns the calls received so far, in order.
func (f *FakeTarget) Calls() []FakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}
