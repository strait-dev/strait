//go:build crash

package crash

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/sourcegraph/conc/pool"
)

// LoadConfig describes a steady trigger load on one job.
type LoadConfig struct {
	JobID string
	// Rate is how many runs per second are triggered. The default is 20.
	Rate int
	// Concurrency bounds triggers in flight. The default is 16.
	Concurrency int
	// TriggerTimeout bounds one trigger, retries across API restarts
	// included. The default is 60 s.
	TriggerTimeout time.Duration
	// KeyPrefix starts every trigger key. The default is "run".
	KeyPrefix string
}

// Load triggers runs at a steady rate until Stop.
type Load struct {
	cancel context.CancelFunc
	ticker conc.WaitGroup
	sent   *pool.Pool

	mu       sync.Mutex
	accepted map[string]string
	failed   map[string]error
}

// StartLoad starts triggering runs in the background. Each trigger has its
// own key and retries with that key until it gets a run ID.
func (s *Stack) StartLoad(ctx context.Context, cfg LoadConfig) *Load {
	if cfg.Rate <= 0 {
		cfg.Rate = 20
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 16
	}
	if cfg.TriggerTimeout <= 0 {
		cfg.TriggerTimeout = 60 * time.Second
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "run"
	}
	tickCtx, cancel := context.WithCancel(ctx)
	l := &Load{
		cancel:   cancel,
		sent:     pool.New().WithMaxGoroutines(cfg.Concurrency),
		accepted: make(map[string]string),
		failed:   make(map[string]error),
	}
	l.ticker.Go(func() {
		tick := time.NewTicker(time.Second / time.Duration(cfg.Rate))
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-tickCtx.Done():
				return
			case <-tick.C:
			}
			key := fmt.Sprintf("%s-%06d", cfg.KeyPrefix, i)
			// Go blocks while Concurrency triggers are in flight, which slows
			// the load while the API restarts instead of piling up requests.
			l.sent.Go(func() {
				// Triggers keep going after Stop so no accepted run is dropped.
				tctx, tcancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.TriggerTimeout)
				defer tcancel()
				runID, err := s.TriggerRun(tctx, cfg.JobID, key)
				l.mu.Lock()
				defer l.mu.Unlock()
				if err != nil {
					l.failed[key] = err
					return
				}
				l.accepted[key] = runID
			})
		}
	})
	return l
}

// Stop ends the load, waits for triggers in flight, and returns each
// accepted key with its run ID, plus each key whose trigger never got one.
func (l *Load) Stop() (accepted map[string]string, failed map[string]error) {
	l.cancel()
	l.ticker.Wait()
	l.sent.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.accepted, l.failed
}
