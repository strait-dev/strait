//go:build crash

package crash

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"

	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil/stack"
)

// trueValue is how a flag is set in a header or a process environment.
const trueValue = "true"

// stackName keys the containers, database and project of every crash stack.
const stackName = "crash"

// The parts of a stack that internal/testutil/stack owns, named here as the
// crash tests have always named them.
type (
	Config         = stack.Config
	ProcessSpec    = stack.ProcessSpec
	Mode           = stack.Mode
	Process        = stack.Process
	Endpoint       = stack.Endpoint
	EndpointConfig = stack.EndpointConfig
	Call           = stack.Call
	Clock          = stack.Clock
	goroutines     = stack.Goroutines
	callLog        = stack.CallLog
	hold           = stack.Holder
)

const (
	ModeAPI     = stack.ModeAPI
	ModeEngine  = stack.ModeEngine
	ModeGateway = stack.ModeGateway
	ModeAll     = stack.ModeAll

	BinaryEnv         = stack.BinaryEnv
	LeaseEnv          = stack.LeaseEnv
	LogDirEnv         = stack.LogDirEnv
	ClockFileEnv      = stack.ClockFileEnv
	KeyHeader         = stack.KeyHeader
	IdempotencyHeader = stack.IdempotencyHeader

	apiName = stack.APIName
)

// ErrNoAPI means no process that serves the API is running.
var ErrNoAPI = stack.ErrNoAPI

// Binary returns the path of a strait binary built with -tags crash, so kill
// points are armed. The build runs once per test binary.
func Binary(tb testing.TB) string {
	tb.Helper()
	return stack.Binary(tb)
}

// ClockBinary returns a strait binary built like Binary with the clock overlay.
func ClockBinary(tb testing.TB) string {
	tb.Helper()
	return stack.ClockBinary(tb)
}

// NewClock creates an offset file at zero offset.
func NewClock(tb testing.TB) *Clock {
	tb.Helper()
	return stack.NewClock(tb)
}

// DefaultProcesses is one API process and two engine processes.
func DefaultProcesses() []ProcessSpec { return stack.DefaultProcesses() }

// Stack is a running strait deployment of internal/testutil/stack, with what
// the crash checks add: the runs a test already reported as a known engine miss.
type Stack struct {
	*stack.Stack

	// excluded holds runs a test already reported as a known engine miss, so
	// the checks that follow in the same stack do not report them again.
	excludeMu sync.Mutex
	excluded  map[string]bool
}

// Start brings a stack up and registers Stop with tb.Cleanup. It fails the
// test when a dependency or a process does not come up. Every crash stack keys
// its containers, database and project with "crash", and its requests give the
// API's ids their public form.
func Start(tb testing.TB, cfg Config) *Stack {
	tb.Helper()
	if cfg.Name == "" {
		cfg.Name = stackName
	}
	if cfg.Transport == nil {
		cfg.Transport = publicidtest.Transport{}
	}
	return &Stack{Stack: stack.Start(tb, cfg)}
}

// Exclude drops runs, with their calls and effects, from every later invariant
// check of this stack. A test
// that found a run lost to a filed bug, and reported it once, uses it so the
// checks of the subtests after it measure their own runs.
func (s *Stack) Exclude(runIDs ...string) {
	s.excludeMu.Lock()
	defer s.excludeMu.Unlock()
	if s.excluded == nil {
		s.excluded = make(map[string]bool)
	}
	for _, id := range runIDs {
		s.excluded[id] = true
	}
}

func (s *Stack) isExcluded(runID string) bool {
	s.excludeMu.Lock()
	defer s.excludeMu.Unlock()
	return s.excluded[runID]
}

func (s *Stack) dropExcluded(runs []RunState) []RunState {
	s.excludeMu.Lock()
	defer s.excludeMu.Unlock()
	if len(s.excluded) == 0 {
		return runs
	}
	return slices.DeleteFunc(slices.Clone(runs), func(r RunState) bool { return s.excluded[r.ID] })
}

func (s *Stack) addCloser(fn func()) { s.AddCloser(fn) }

func (s *Stack) allEndpoints() []*Endpoint { return s.Endpoints() }

func (s *Stack) apiProcess() *Process { return s.APIProcess() }

// post sends a JSON POST as the harness's internal client.
func (s *Stack) post(ctx context.Context, path, idempotencyKey string, body, out any) (int, error) {
	return s.Post(ctx, path, idempotencyKey, body, out)
}

// postAs is post with an optional actor.
func (s *Stack) postAs(ctx context.Context, path, idempotencyKey, actor string, body, out any) (int, error) {
	return s.PostAs(ctx, path, idempotencyKey, actor, body, out)
}

// postWithHeader is post with headers of the caller's own.
func (s *Stack) postWithHeader(ctx context.Context, path string, header http.Header, body, out any) (int, error) {
	return s.PostWithHeader(ctx, path, header, body, out)
}

func raise(err error) { stack.Raise(err) }

func randomHex(n int) string { return stack.RandomHex(n) }

func freePort() (int, error) { return stack.FreePort() }

func removeBuiltBinaries() { stack.RemoveBuiltBinaries() }

// ByKey groups calls by the key they carried, keeping arrival order.
func ByKey(calls []Call) map[string][]Call { return stack.ByKey(calls) }

// signal wakes every goroutine that waits on it. Its owner's mutex guards it,
// and a waiter reads wait under that mutex before it unlocks and blocks.
type signal struct{ ch chan struct{} }

func (s *signal) wait() <-chan struct{} {
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	return s.ch
}

func (s *signal) broadcast() {
	if s.ch != nil {
		close(s.ch)
		s.ch = nil
	}
}
