//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"strait/internal/crashpoint"
)

// secondSeedMix derives the generator's second seed word from the plan's seed.
const secondSeedMix = 0x9e3779b97f4a7c15

// SeedEnv names the environment variable that fixes the random choices of a
// scheduled kill loop, so a failing run can be repeated.
const SeedEnv = "STRAIT_CRASH_SEED"

// SeedFromEnv returns the seed from STRAIT_CRASH_SEED, or def when it is
// unset. A value that is not an unsigned integer fails the test.
func SeedFromEnv(tb testing.TB, def uint64) uint64 {
	tb.Helper()
	raw := os.Getenv(SeedEnv)
	if raw == "" {
		return def
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		tb.Fatalf("crash harness: %s=%q is not an unsigned integer", SeedEnv, raw)
	}
	return n
}

// ScheduledKillPlan describes a kill loop whose kill points are not left to
// chance. RunKills arms a point at a small probability, so whether a point
// fires in a run of N kills is itself random. Here one target at a time is armed
// with one point at probability 1, in a fixed order, so every point fires a
// known number of times, and only the timing of the other kills is random,
// drawn from Seed.
type ScheduledKillPlan struct {
	// Kills is how many kills the loop runs before it returns: the kill point
	// self-kills, the SIGKILLs that arm a point, and the random SIGKILLs.
	Kills int
	// Targets are the processes the loop kills and restarts.
	Targets []*Process
	// Points are the kill points armed in each target, by process name, in
	// order. A target with none is only killed at random.
	Points map[string][]crashpoint.Point
	// BlockLen is how many consecutive kill points one target is armed with
	// before the next target takes over. The default is the target's number of
	// points, and 3 for a target with one.
	BlockLen int
	// RandomEvery adds one SIGKILL at a random time to a random target that is
	// not armed after this many kill point kills. The default is 5; a negative
	// value turns random kills off.
	RandomEvery int
	// Seed draws every random choice of the loop.
	Seed uint64
	// MinGap and MaxGap bound the wait before an arming or random kill. The
	// defaults are 100 ms and 800 ms.
	MinGap, MaxGap time.Duration
	// RestartTimeout bounds one restart. The default is 60 s.
	RestartTimeout time.Duration
	// PointTimeout bounds how long an armed point may take to fire. The default
	// is 3 minutes. A point that does not fire in time is a finding: no run
	// reaches it.
	PointTimeout time.Duration
}

// pointKill is one scheduled kill point self-kill.
type pointKill struct {
	Target string
	Point  crashpoint.Point
}

// killSchedule returns the first n kill point self-kills of the plan: each
// target in turn is armed with its points in order for one block, and the
// blocks repeat. Targets with no points are left out.
func killSchedule(order []string, points map[string][]crashpoint.Point, blockLen, n int) []pointKill {
	var blocks [][]pointKill
	for _, name := range order {
		list := points[name]
		if len(list) == 0 {
			continue
		}
		length := blockLen
		if length <= 0 {
			const minBlockLen = 3
			length = max(len(list), minBlockLen)
		}
		block := make([]pointKill, 0, length)
		for i := range length {
			block = append(block, pointKill{Target: name, Point: list[i%len(list)]})
		}
		blocks = append(blocks, block)
	}
	if len(blocks) == 0 {
		return nil
	}
	out := make([]pointKill, 0, n)
	for len(out) < n {
		for _, block := range blocks {
			out = append(out, block...)
		}
	}
	return out[:n]
}

// RunScheduledKills runs the plan and returns once plan.Kills kills happened and
// every target runs again with its kill points disarmed. ByPoint counts the
// self-kills per point. It runs in the caller's goroutine and polls, so it
// starts no goroutines.
func RunScheduledKills(ctx context.Context, plan ScheduledKillPlan) (KillStats, error) {
	if plan.Kills <= 0 || len(plan.Targets) == 0 {
		return KillStats{}, errors.New("kill plan needs kills > 0 and at least one target")
	}
	l := newScheduledLoop(ctx, plan)
	return l.run()
}

// scheduledLoop is the state of one RunScheduledKills.
type scheduledLoop struct {
	ctx     context.Context //nolint:containedctx // the struct is one call's locals and never outlives it
	plan    ScheduledKillPlan
	rng     *rand.Rand
	byName  map[string]*Process
	stats   KillStats
	hits    map[*Process]map[crashpoint.Point]int
	restart func(*Process) error
	// schedule holds the self-kills the loop is working through, and next is
	// the index of the one that is armed.
	schedule []pointKill
	next     int
}

func newScheduledLoop(ctx context.Context, plan ScheduledKillPlan) *scheduledLoop {
	if plan.MinGap <= 0 {
		plan.MinGap = 100 * time.Millisecond
	}
	if plan.MaxGap <= plan.MinGap {
		plan.MaxGap = max(plan.MinGap*2, 800*time.Millisecond)
	}
	if plan.RestartTimeout <= 0 {
		plan.RestartTimeout = 60 * time.Second
	}
	if plan.PointTimeout <= 0 {
		plan.PointTimeout = 3 * time.Minute
	}
	if plan.RandomEvery == 0 {
		plan.RandomEvery = 5
	}
	l := &scheduledLoop{
		ctx:    ctx,
		plan:   plan,
		rng:    rand.New(rand.NewPCG(plan.Seed, plan.Seed^secondSeedMix)), //nolint:gosec // reproducible kill timing needs no cryptographic randomness
		byName: make(map[string]*Process, len(plan.Targets)),
		stats:  KillStats{ByPoint: make(map[crashpoint.Point]int)},
		hits:   make(map[*Process]map[crashpoint.Point]int, len(plan.Targets)),
	}
	for _, p := range plan.Targets {
		l.byName[p.Name()] = p
		l.hits[p] = p.CrashpointHits()
	}
	l.restart = func(p *Process) error {
		var err error
		for range 3 {
			rctx, cancel := context.WithTimeout(ctx, plan.RestartTimeout)
			err = p.Start(rctx)
			cancel()
			if err == nil {
				l.stats.Restarts++
				return nil
			}
			// A start that ended at its kill point is not retried here: the
			// caller counts it and arms the next step.
			if ctx.Err() != nil || p.SelfKilled() {
				break
			}
		}
		return fmt.Errorf("restart %s: %w", p.Name(), err)
	}
	return l
}

func (l *scheduledLoop) gap() time.Duration {
	return l.plan.MinGap + time.Duration(l.rng.Int64N(int64(l.plan.MaxGap-l.plan.MinGap)))
}

func (l *scheduledLoop) done() bool { return l.stats.Total >= l.plan.Kills }

//nolint:cyclop,gocognit,gocyclo // crash harness: one scenario read top to bottom, proved only by the kill suite
func (l *scheduledLoop) run() (KillStats, error) {
	start := time.Now()
	names := make([]string, len(l.plan.Targets))
	for i, p := range l.plan.Targets {
		names[i] = p.Name()
	}
	// Each step is one kill point self-kill, so Kills steps are enough.
	l.schedule = killSchedule(names, l.plan.Points, l.plan.BlockLen, l.plan.Kills)

	var armed *Process
	sincePoint := 0
	for !l.done() {
		if err := l.ctx.Err(); err != nil {
			return l.stats, fmt.Errorf("kill loop stopped after %d kills: %w", l.stats.Total, err)
		}
		if l.next >= len(l.schedule) {
			// No point to arm: kill at random times only.
			if err := l.randomKill(nil); err != nil {
				return l.stats, err
			}
			continue
		}
		step := l.schedule[l.next]
		target := l.byName[step.Target]

		// A new block: arm its target by a SIGKILL and a restart with the point
		// armed.
		if armed != target {
			var err error
			if armed, err = l.arm(target); err != nil {
				return l.stats, err
			}
			continue
		}
		if err := l.waitFire(target, step); err != nil {
			return l.stats, err
		}
		sincePoint++
		if l.done() {
			break
		}
		// Restart with the next point of the block armed, or disarmed when the
		// block is over.
		var err error
		if armed, err = l.startFor(target); err != nil {
			return l.stats, err
		}
		if l.plan.RandomEvery > 0 && sincePoint%l.plan.RandomEvery == 0 {
			if err := l.randomKill(armed); err != nil {
				return l.stats, err
			}
		}
	}
	return l.finish(start)
}

// finish disarms the kill points and restarts every target, so recovery is
// measured on a whole stack. These last kills are not counted in Total.
func (l *scheduledLoop) finish(start time.Time) (KillStats, error) {
	l.collectHits()
	for _, p := range l.plan.Targets {
		p.SetEnv(crashpoint.EnvVar, "")
		if err := p.Kill(); err != nil {
			return l.stats, err
		}
		countCrash(p, &l.stats)
		if err := l.restart(p); err != nil {
			return l.stats, err
		}
		p.UnsetEnv(crashpoint.EnvVar)
	}
	l.stats.Duration = time.Since(start)
	return l.stats, nil
}

// arm kills the target at a random time and starts it with the point of the
// next step armed at probability 1. The kill counts as a harness kill. It
// returns the target when a point is still armed in it.
func (l *scheduledLoop) arm(p *Process) (*Process, error) {
	if err := sleepCtx(l.ctx, l.gap()); err != nil {
		return nil, fmt.Errorf("kill loop stopped after %d kills: %w", l.stats.Total, err)
	}
	if p.Running() {
		if err := killVictim(p, &l.stats); err != nil {
			return nil, err
		}
	} else {
		countCrash(p, &l.stats)
	}
	return l.startFor(p)
}

// startFor starts p with the point of the next step armed when that step is its
// own, and disarmed otherwise. A target under load can reach its point before it
// is ready: that start ends in the kill point, which counts as the step's
// self-kill, and the next step starts it again.
func (l *scheduledLoop) startFor(p *Process) (*Process, error) {
	for !l.done() {
		var armed *Process
		if l.next < len(l.schedule) && l.schedule[l.next].Target == p.Name() {
			p.SetEnv(crashpoint.EnvVar, string(l.schedule[l.next].Point)+"=1")
			armed = p
		} else {
			p.UnsetEnv(crashpoint.EnvVar)
		}
		err := l.restart(p)
		switch {
		case err == nil:
			return armed, nil
		case armed != nil && p.SelfKilled():
			l.countSelfKill()
		default:
			return nil, err
		}
	}
	return nil, nil //nolint:nilnil // nil process means no kill point is armed
}

// countSelfKill counts the kill point the last incarnation of a target died at
// and moves to the next step.
func (l *scheduledLoop) countSelfKill() {
	l.stats.Crashpoint++
	l.stats.Total = l.stats.Harness + l.stats.Crashpoint
	l.next++
	l.collectHits()
}

// waitFire waits until the armed target kills itself at the scheduled point.
func (l *scheduledLoop) waitFire(p *Process, step pointKill) error {
	deadline := time.Now().Add(l.plan.PointTimeout)
	for p.Running() {
		if err := sleepCtx(l.ctx, 20*time.Millisecond); err != nil {
			return fmt.Errorf("kill loop stopped after %d kills: %w", l.stats.Total, err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("kill point %s did not fire in %s on %s after %d kills: no run reaches it", step.Point, l.plan.PointTimeout, step.Target, l.stats.Total)
		}
	}
	if !p.SelfKilled() {
		l.stats.Unexpected++
		l.stats.Total = l.stats.Harness + l.stats.Crashpoint
		// The process is armed again with the same step.
		return l.restart(p)
	}
	l.countSelfKill()
	return nil
}

// collectHits adds the kill points the targets died at since the last call.
func (l *scheduledLoop) collectHits() {
	for p, before := range l.hits {
		now := p.CrashpointHits()
		for name, n := range now {
			if d := n - before[name]; d > 0 {
				l.stats.ByPoint[name] += d
			}
		}
		l.hits[p] = now
	}
}

// randomKill kills a random running target other than keep, and restarts it.
func (l *scheduledLoop) randomKill(keep *Process) error {
	var victims []*Process
	for _, p := range l.plan.Targets {
		if p != keep && p.Running() {
			victims = append(victims, p)
		}
	}
	if err := sleepCtx(l.ctx, l.gap()); err != nil {
		return fmt.Errorf("kill loop stopped after %d kills: %w", l.stats.Total, err)
	}
	if len(victims) == 0 {
		return nil
	}
	victim := victims[l.rng.IntN(len(victims))]
	if !victim.Running() {
		return nil
	}
	if err := killVictim(victim, &l.stats); err != nil {
		return err
	}
	return l.restart(victim)
}
