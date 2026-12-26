//go:build crash

package crash

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

// RollConfig describes a rolling deploy.
type RollConfig struct {
	// Grace is how long a process may take to end after SIGTERM before the platform kills
	// it. The default is a minute.
	Grace time.Duration
	// Pause is the time between a process that is ready and the stop of the next one. The
	// default is none.
	Pause time.Duration
	// BeforeStop, when set, runs before each process is stopped.
	BeforeStop func(ctx context.Context, p *Process) error
	// Replaced, when set, runs once the new process is ready, before Pause.
	Replaced func(ctx context.Context, p *Process) error
}

// Replacement is what replacing one process took.
type Replacement struct {
	Process *Process
	// Stopping is when the process got SIGTERM.
	Stopping time.Time
	// Drained is how long it ran on after that, and Away how long no process took traffic
	// in its place, from SIGTERM to the readiness of the next one.
	Drained, Away time.Duration
	// ExitCode is what the stopped process exited with.
	ExitCode int
}

// Roll replaces the processes one after the other, as a rolling deploy does: each gets
// SIGTERM, ends by itself, and is started again, and the next one waits until its
// readiness check passes. It starts a process that was not running. A process that does
// not end within the grace is killed, and one that does not get ready stays down; both
// end the deploy with an error and leave the rest untouched.
//
// A new process has the ports of the old one, so a client finds it at the same address.
func (s *Stack) Roll(ctx context.Context, cfg RollConfig, procs ...*Process) ([]Replacement, error) {
	if cfg.Grace <= 0 {
		cfg.Grace = time.Minute
	}
	done := make([]Replacement, 0, len(procs))
	for i, p := range procs {
		if i > 0 {
			if err := sleepCtx(ctx, cfg.Pause); err != nil {
				return done, err
			}
		}
		r, err := s.replace(ctx, cfg, p)
		if err != nil {
			return done, fmt.Errorf("replace %s: %w", p.Name(), err)
		}
		done = append(done, r)
	}
	return done, nil
}

func (s *Stack) replace(ctx context.Context, cfg RollConfig, p *Process) (Replacement, error) {
	if cfg.BeforeStop != nil {
		if err := cfg.BeforeStop(ctx, p); err != nil {
			return Replacement{}, err
		}
	}
	r := Replacement{Process: p, Stopping: time.Now()}
	tctx, cancel := context.WithTimeout(ctx, cfg.Grace)
	defer cancel()
	if err := p.Terminate(tctx); err != nil {
		return Replacement{}, err
	}
	r.Drained, r.ExitCode = time.Since(r.Stopping), p.ExitCode()
	if err := p.Start(ctx); err != nil {
		return Replacement{}, err
	}
	if err := s.waitTakesTraffic(ctx, p); err != nil {
		return Replacement{}, err
	}
	r.Away = time.Since(r.Stopping)
	if cfg.Replaced != nil {
		if err := cfg.Replaced(ctx, p); err != nil {
			return Replacement{}, err
		}
	}
	return r, nil
}

// waitTakesTraffic waits for the check that a load balancer reads. Start has waited for
// less: that the process answers, or that its executor runs.
func (s *Stack) waitTakesTraffic(ctx context.Context, p *Process) error {
	ctx, cancel := context.WithTimeout(ctx, p.ReadyWait())
	defer cancel()
	path := "/readyz"
	if p.ServesAPI() {
		path = "/health/ready"
	}
	last := "no answer"
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.BaseURL()+path, http.NoBody)
		if err != nil {
			return fmt.Errorf("readiness request: %w", err)
		}
		if resp, err := s.HTTPClient().Do(req); err == nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			last = fmt.Sprintf("%d %s", resp.StatusCode, body)
		}
		if err := sleepCtx(ctx, readyPoll); err != nil {
			return fmt.Errorf("readiness check, last %s: %w", last, err)
		}
	}
}
