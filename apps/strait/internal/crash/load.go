//go:build crash

package crash

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/leonardomso/tick"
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

// PipelineLoadConfig describes a steady trigger load on one pipeline.
type PipelineLoadConfig struct {
	PipelineID string
	// Rate is how many pipeline runs per second are triggered. The default
	// is 2.
	Rate int
	// Concurrency bounds triggers in flight. The default is 8.
	Concurrency int
	// TriggerTimeout bounds one trigger, retries included. The default is
	// 60 s.
	TriggerTimeout time.Duration
	// KeyPrefix starts every trigger key. The default is "pipeline".
	KeyPrefix string
}

// Load triggers runs of a job, or pipeline runs of a pipeline, at a steady
// rate until Stop.
type Load struct {
	cancel context.CancelFunc
	// abort ends the triggers in flight, which Stop otherwise waits for.
	abort context.CancelFunc
	loop  goroutines

	mu       sync.Mutex
	accepted map[string]string
	failed   map[string]error
}

// PipelineLoad is a Load that triggers pipeline runs.
type PipelineLoad = Load

// loadParams is a load's settings after defaults.
type loadParams struct {
	rate, concurrency int
	timeout           time.Duration
	prefix            string
}

// The default trigger rate a second and the triggers in flight of each load.
const (
	runLoadRate             = 20
	runLoadConcurrency      = 16
	pipelineLoadRate        = 2
	pipelineLoadConcurrency = 8
)

func (p loadParams) withDefaults(rate, concurrency int, prefix string) loadParams {
	if p.rate <= 0 {
		p.rate = rate
	}
	if p.concurrency <= 0 {
		p.concurrency = concurrency
	}
	if p.timeout <= 0 {
		p.timeout = defaultLoadTimeout
	}
	if p.prefix == "" {
		p.prefix = prefix
	}
	return p
}

// StartLoad starts triggering runs in the background. Each trigger has its
// own key and retries with that key until it gets a run ID. The load stops
// with the stack when the test did not stop it.
func (s *Stack) StartLoad(ctx context.Context, cfg LoadConfig) *Load {
	p := loadParams{cfg.Rate, cfg.Concurrency, cfg.TriggerTimeout, cfg.KeyPrefix}.withDefaults(runLoadRate, runLoadConcurrency, "run")
	return s.startLoad(ctx, p, func(ctx context.Context, key string) (string, error) {
		return s.TriggerRun(ctx, cfg.JobID, key)
	})
}

// StartPipelineLoad starts triggering pipeline runs in the background, with
// the same key and retry rules as StartLoad.
func (s *Stack) StartPipelineLoad(ctx context.Context, cfg PipelineLoadConfig) *PipelineLoad {
	p := loadParams{cfg.Rate, cfg.Concurrency, cfg.TriggerTimeout, cfg.KeyPrefix}.withDefaults(pipelineLoadRate, pipelineLoadConcurrency, "pipeline")
	return s.startLoad(ctx, p, func(ctx context.Context, key string) (string, error) {
		return s.TriggerPipeline(ctx, cfg.PipelineID, key)
	})
}

func (s *Stack) startLoad(ctx context.Context, p loadParams, trigger func(context.Context, string) (string, error)) *Load {
	tickCtx, cancel := context.WithCancel(ctx)
	// Triggers keep going after Stop so no accepted run is dropped; only the
	// stack's teardown aborts them.
	trigCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	l := &Load{
		cancel:   cancel,
		abort:    abort,
		accepted: make(map[string]string),
		failed:   make(map[string]error),
	}
	send := func(key string) {
		tctx, tcancel := context.WithTimeout(trigCtx, p.timeout)
		defer tcancel()
		runID, err := trigger(tctx, key)
		l.mu.Lock()
		defer l.mu.Unlock()
		if err != nil {
			l.failed[key] = err
			return
		}
		l.accepted[key] = runID
	}
	l.loop.Go("load "+p.prefix, func() {
		// The context of the group ends only when a trigger panics.
		_, err := tick.Run(context.WithoutCancel(ctx), tick.Limit(p.concurrency), func(group context.Context, g *tick.Group) (tick.None, error) {
			due := time.NewTicker(time.Second / time.Duration(p.rate))
			defer due.Stop()
			for i := 0; ; i++ {
				select {
				case <-tickCtx.Done():
					return tick.None{}, nil
				case <-group.Done():
					return tick.None{}, nil
				case <-due.C:
				}
				key := fmt.Sprintf("%s-%06d", p.prefix, i)
				// Go blocks while Concurrency triggers are in flight, which slows
				// the load while the API restarts instead of piling up requests.
				g.Go("trigger", func(context.Context) (tick.None, error) {
					send(key)
					return tick.None{}, nil
				})
			}
		})
		raise(err)
	})
	s.addCloser(func() {
		l.abort()
		l.wait()
	})
	return l
}

// Stop ends the load, waits for triggers in flight, and returns each
// accepted key with its run ID, plus each key whose trigger never got one.
// It returns copies and may be called again.
func (l *Load) Stop() (accepted map[string]string, failed map[string]error) {
	l.wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.accepted), maps.Clone(l.failed)
}

// wait ends the load and waits for the triggers in flight. It is safe to
// call more than once.
func (l *Load) wait() {
	l.cancel()
	l.loop.Wait()
}
