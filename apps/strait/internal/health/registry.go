package health

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
)

type Status string

const (
	StatusUp       Status = "up"
	StatusDown     Status = "down"
	StatusDegraded Status = "degraded"
)

type ComponentResult struct {
	Name      string        `json:"name"`
	Status    Status        `json:"status"`
	Latency   time.Duration `json:"-"`
	LatencyMs int64         `json:"latency_ms"`
	Error     string        `json:"error,omitempty"`
}

type CheckResult struct {
	Status     Status            `json:"status"`
	Components []ComponentResult `json:"components"`
}

type Checker interface {
	Name() string
	Check(ctx context.Context) error
}

type Registry struct {
	mu       sync.Mutex
	checkers atomic.Pointer[[]Checker]
}

func NewRegistry() *Registry {
	r := &Registry{}
	r.storeCheckers(nil)
	return r
}

func (r *Registry) Register(c Checker) {
	r.mu.Lock()
	defer r.mu.Unlock()

	current := r.loadCheckers()
	next := make([]Checker, len(current)+1)
	copy(next, current)
	next[len(current)] = c
	r.storeCheckers(next)
}

// CheckAll runs every check at once and waits for all of them, also when ctx has
// ended: a check that never ran would count as up. A panic of a check is raised
// again here.
func (r *Registry) CheckAll(ctx context.Context) CheckResult {
	checkers := r.loadCheckers()

	results := make([]ComponentResult, len(checkers))
	err := tick.ForEachIndex(context.WithoutCancel(ctx), tick.NoLimit, "health-check", len(checkers), func(_ context.Context, i int) error {
		results[i] = runCheck(ctx, checkers[i])
		return nil
	})
	if err != nil {
		// The checks return no error of their own, so this is a panic.
		if panicked, ok := errors.AsType[*tick.PanicError](err); ok {
			panic(fmt.Sprintf("%v\n%s", panicked, panicked.Stack))
		}
		panic(err)
	}

	overall := StatusUp
	for i, cr := range results {
		if cr.Status == StatusDown {
			//nolint:nilaway // results is sized from the checkers
			if IsCritical(checkers[i]) {
				overall = StatusDown
				break
			}
			if overall != StatusDown {
				overall = StatusDegraded
			}
		}
	}

	return CheckResult{
		Status:     overall,
		Components: results,
	}
}

func runCheck(ctx context.Context, checker Checker) ComponentResult {
	start := time.Now()
	err := checker.Check(ctx)
	latency := time.Since(start)

	result := ComponentResult{
		Name:      checker.Name(),
		Status:    StatusUp,
		Latency:   latency,
		LatencyMs: latency.Milliseconds(),
	}
	if err != nil {
		result.Status = StatusDown
		result.Error = err.Error()
	}
	return result
}

func (r *Registry) loadCheckers() []Checker {
	checkers := r.checkers.Load()
	if checkers == nil {
		return nil
	}
	return *checkers
}

func (r *Registry) storeCheckers(checkers []Checker) {
	r.checkers.Store(&checkers)
}

type CheckerFunc struct {
	name    string
	checkFn func(ctx context.Context) error
}

func NewChecker(name string, fn func(ctx context.Context) error) Checker {
	return &CheckerFunc{name: name, checkFn: fn}
}

func (c *CheckerFunc) Name() string                    { return c.name }
func (c *CheckerFunc) Check(ctx context.Context) error { return c.checkFn(ctx) }
