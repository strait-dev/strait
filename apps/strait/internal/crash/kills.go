//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	"strait/internal/crashpoint"
)

// KillsEnv names the environment variable that sets how many kills a kill
// loop runs. A phase exit sets 1,000, the P0 pass bar.
const KillsEnv = "STRAIT_CRASH_KILLS"

// KillsFromEnv returns the kill count from STRAIT_CRASH_KILLS, or def when it
// is unset. A value that is not a positive integer fails the test.
func KillsFromEnv(tb testing.TB, def int) int {
	tb.Helper()
	raw := os.Getenv(KillsEnv)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		tb.Fatalf("crash harness: %s=%q is not a positive integer", KillsEnv, raw)
	}
	return n
}

// KillPlan describes a kill loop.
type KillPlan struct {
	// Kills is how many kills the loop runs before it returns. Harness
	// SIGKILLs and kill point self-kills both count.
	Kills int
	// Targets are the processes the loop kills and restarts.
	Targets []*Process
	// MinGap and MaxGap bound the random wait between two harness kills. The
	// defaults are 100 ms and 1.5 s.
	MinGap, MaxGap time.Duration
	// RestartTimeout bounds one restart. The default is 60 s.
	RestartTimeout time.Duration
}

// KillStats is what a kill loop did.
type KillStats struct {
	// Total is Harness plus Crashpoint.
	Total int
	// Harness counts SIGKILLs the loop sent at a random time.
	Harness int
	// Crashpoint counts processes that killed themselves at a kill point.
	Crashpoint int
	// ByPoint counts self-kills per kill point, including any that fired
	// after the plan's last kill.
	ByPoint map[crashpoint.Point]int
	// Unexpected counts exits that neither the loop nor a kill point caused,
	// such as a panic or a failed start. Each one is a finding.
	Unexpected int
	// Restarts counts process restarts.
	Restarts int
	Duration time.Duration
}

// String is a one-line summary for test logs.
func (k KillStats) String() string {
	return fmt.Sprintf("kills=%d harness=%d crashpoint=%d unexpected=%d restarts=%d by_point=%v duration=%s",
		k.Total, k.Harness, k.Crashpoint, k.Unexpected, k.Restarts, k.ByPoint, k.Duration.Round(time.Millisecond))
}

// RunKills kills plan.Targets at random times, restarts every target that
// exits (killed by the loop or at a kill point), and returns once plan.Kills
// kills happened and every target runs again with its kill points disarmed.
// It runs in the caller's goroutine and polls, so it starts no goroutines.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,nestif // crash harness: one scenario read top to bottom, proved only by the kill suite
func RunKills(ctx context.Context, plan KillPlan) (KillStats, error) {
	if plan.Kills <= 0 || len(plan.Targets) == 0 {
		return KillStats{}, errors.New("kill plan needs kills > 0 and at least one target")
	}
	minGap, maxGap := plan.MinGap, plan.MaxGap
	if minGap <= 0 {
		minGap = 100 * time.Millisecond
	}
	if maxGap <= minGap {
		maxGap = max(minGap*2, 1500*time.Millisecond)
	}
	restartWait := plan.RestartTimeout
	if restartWait <= 0 {
		restartWait = 60 * time.Second
	}
	before := make([]map[crashpoint.Point]int, len(plan.Targets))
	for i, p := range plan.Targets {
		before[i] = p.CrashpointHits()
	}

	stats := KillStats{ByPoint: make(map[crashpoint.Point]int)}
	start := time.Now()
	nextGap := func() time.Duration {
		return minGap + rand.N(maxGap-minGap) //nolint:gosec // kill timing needs no cryptographic randomness
	}
	nextKill := time.Now().Add(nextGap())
	restart := func(p *Process) error {
		var err error
		for range 3 {
			rctx, cancel := context.WithTimeout(ctx, restartWait)
			err = p.Start(rctx)
			cancel()
			if err == nil {
				stats.Restarts++
				return nil
			}
			if ctx.Err() != nil {
				break
			}
		}
		return fmt.Errorf("restart %s: %w", p.Name(), err)
	}

	for stats.Total < plan.Kills {
		if err := ctx.Err(); err != nil {
			return stats, fmt.Errorf("kill loop stopped after %d kills: %w", stats.Total, err)
		}
		for _, p := range plan.Targets {
			if p.Running() || stats.Total >= plan.Kills {
				continue
			}
			if p.SelfKilled() {
				stats.Crashpoint++
			} else {
				stats.Unexpected++
			}
			stats.Total = stats.Harness + stats.Crashpoint
			if err := restart(p); err != nil {
				return stats, err
			}
		}
		if stats.Total < plan.Kills && time.Now().After(nextKill) {
			victim := plan.Targets[rand.N(len(plan.Targets))] //nolint:gosec // victim choice needs no cryptographic randomness
			if victim.Running() {
				if err := killVictim(victim, &stats); err != nil {
					return stats, err
				}
				if err := restart(victim); err != nil {
					return stats, err
				}
			}
			nextKill = time.Now().Add(nextGap())
		}
		_ = sleepCtx(ctx, 20*time.Millisecond)
	}
	// Disarm kill points and restart every target, so recovery is measured on
	// a whole stack. These last kills and any kill point that fired after the
	// plan's last kill are not counted in Total; ByPoint does include them.
	for i, p := range plan.Targets {
		for name, n := range p.CrashpointHits() {
			if d := n - before[i][name]; d > 0 {
				stats.ByPoint[name] += d
			}
		}
		p.SetEnv(crashpoint.EnvVar, "")
		if err := p.Kill(); err != nil {
			return stats, err
		}
		countCrash(p, &stats)
		if err := restart(p); err != nil {
			return stats, err
		}
		p.UnsetEnv(crashpoint.EnvVar)
	}
	stats.Duration = time.Since(start)
	return stats, nil
}

// countCrash counts a target that went down on its own while the loop waited for
// no exit of it, such as between two blocks. A loop asks before it starts the
// target again, which forgets how the last incarnation ended.
func countCrash(p *Process, stats *KillStats) {
	if p.diedOnItsOwn() {
		stats.Unexpected++
	}
}

// killVictim SIGKILLs a running target and counts what ended it. The victim can
// reach a kill point and die between the caller's check and the signal; then
// no signal is sent, and the exit counts as the self-kill it is, not as a
// harness kill. An exit that neither the signal nor a kill point caused is
// unexpected.
func killVictim(p *Process, stats *KillStats) error {
	sent, err := p.TryKill()
	if err != nil {
		return err
	}
	switch {
	case sent:
		stats.Harness++
	case p.SelfKilled():
		stats.Crashpoint++
	default:
		stats.Unexpected++
	}
	stats.Total = stats.Harness + stats.Crashpoint
	return nil
}

// KillAll sends SIGKILL to every process before it waits for any of them,
// then starts them all again in order and waits until each is ready.
func KillAll(ctx context.Context, procs []*Process) error {
	for _, p := range procs {
		if _, err := p.signal(syscall.SIGKILL); err != nil {
			return err
		}
	}
	for _, p := range procs {
		if err := p.Kill(); err != nil {
			return err
		}
	}
	for _, p := range procs {
		if err := p.Start(ctx); err != nil {
			return err
		}
	}
	return nil
}
