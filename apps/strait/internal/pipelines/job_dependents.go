package pipelines

import (
	"context"
	"sync"
	"time"

	storepkg "strait/internal/store"
)

const (
	// jobDependentsTTL bounds an answer against a dependency written some way
	// that sends no notification.
	jobDependentsTTL   = time.Minute
	jobDependentsLimit = 10_000
	jobDependentsRetry = time.Second
)

// jobDependents remembers the jobs no other job depends on, so the end of one of
// their runs costs no query. It answers only while a listener hears of new
// dependencies. generation moves whenever an answer may have gone stale, so a
// lookup that raced a notification is not remembered.
type jobDependents struct {
	mu         sync.Mutex
	none       map[string]time.Time
	generation uint64
	listening  bool
}

// lookup reports whether jobID is known to have no dependents, and the
// generation a fresh answer has to be remembered under.
func (c *jobDependents) lookup(jobID string) (none bool, generation uint64) {
	if c == nil {
		return false, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	expires, ok := c.none[jobID]
	return ok && time.Now().Before(expires), c.generation
}

func (c *jobDependents) remember(jobID string, generation uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.listening || generation != c.generation {
		return
	}
	if len(c.none) >= jobDependentsLimit {
		clear(c.none)
	}
	c.none[jobID] = time.Now().Add(jobDependentsTTL)
}

func (c *jobDependents) forget(jobID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	delete(c.none, jobID)
}

// reset drops every answer and says whether new ones may be remembered.
func (c *jobDependents) reset(listening bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.listening = listening
	c.none = map[string]time.Time{}
}

// WithJobDependentsCache remembers which jobs have no dependents while
// ListenForJobDependencies runs.
func (s *StepCallback) WithJobDependentsCache() *StepCallback {
	s.jobDependents = &jobDependents{none: map[string]time.Time{}}
	return s
}

// ShareJobDependentsCache makes s answer from owner's cache, which owner's
// ListenForJobDependencies keeps current for both.
func (s *StepCallback) ShareJobDependentsCache(owner *StepCallback) *StepCallback {
	s.jobDependents = owner.jobDependents
	return s
}

// ListenForJobDependencies keeps the job dependents cache current until ctx
// ends. sessionURL must reach PostgreSQL without a transaction-mode pooler.
func (s *StepCallback) ListenForJobDependencies(ctx context.Context, sessionURL string) {
	if s.jobDependents == nil {
		return
	}
	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()
	for ctx.Err() == nil {
		if err := s.hearJobDependencies(ctx, sessionURL); err != nil && ctx.Err() == nil {
			s.logger.Warn("job dependency listener failed", "error", err)
		}
		timer.Reset(jobDependentsRetry)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
}

func (s *StepCallback) hearJobDependencies(ctx context.Context, sessionURL string) error {
	listener, err := storepkg.ListenForJobDependencies(ctx, sessionURL)
	if err != nil {
		return err
	}
	defer func() {
		s.jobDependents.reset(false)
		if err := listener.Close(ctx); err != nil {
			s.logger.Warn("job dependency listener close failed", "error", err)
		}
	}()
	s.jobDependents.reset(true)
	for {
		jobID, err := listener.Next(ctx)
		if err != nil {
			return err
		}
		s.jobDependents.forget(jobID)
		// A run of jobID may have ended while the notification was on its way and
		// been answered from the cache, so release what waits for it now.
		s.releaseDependents(ctx, jobID)
	}
}
