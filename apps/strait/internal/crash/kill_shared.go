//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/crashpoint"
)

// SharedKillPlan describes a kill loop for work that any one of several
// processes may take, such as a leased log drain batch. RunScheduledKills arms
// one process at a time, which proves nothing there: which process takes the
// work is a race, and the one restarted last to be armed can lose it every
// time. Here every target is armed with the same point, and whichever takes the
// work dies at it.
type SharedKillPlan struct {
	// Kills is how many kills the loop runs before it returns: the kill point
	// self-kills and the SIGKILLs that arm a point.
	Kills int
	// Targets are the processes that may take the work.
	Targets []*Process
	// Points are armed one after the other, for BlockLen self-kills each, and
	// then again from the first.
	Points []crashpoint.Point
	// BlockLen is how many self-kills one point is armed for.
	BlockLen int
	// Seed draws the wait before each arming.
	Seed uint64
	// PointTimeout bounds how long the armed targets may take to reach the
	// point. The default is 3 minutes.
	PointTimeout time.Duration
}

// RunSharedKills runs the plan and returns once plan.Kills kills happened and
// every target runs again with its kill points disarmed. ByPoint counts the
// self-kills per point. It runs in the caller's goroutine and polls.
func RunSharedKills(ctx context.Context, plan SharedKillPlan) (KillStats, error) {
	if plan.Kills <= 0 || plan.BlockLen <= 0 || len(plan.Targets) == 0 || len(plan.Points) == 0 {
		return KillStats{}, errors.New("shared kill plan needs kills > 0, a block length, targets, and points")
	}
	l := newScheduledLoop(ctx, ScheduledKillPlan{
		Kills: plan.Kills, Targets: plan.Targets, Seed: plan.Seed, PointTimeout: plan.PointTimeout,
	})
	start := time.Now()
	for block := 0; !l.done(); block++ {
		if err := l.runBlock(plan.Points[block%len(plan.Points)], plan.BlockLen); err != nil {
			return l.stats, err
		}
	}
	return l.finish(start)
}

// runBlock arms every target with point and waits until blockLen of them died
// at it, restarting each one armed.
//
//nolint:cyclop,gocognit,gocyclo // crash harness: one scenario read top to bottom, proved only by the kill suite
func (l *scheduledLoop) runBlock(point crashpoint.Point, blockLen int) error {
	if err := sleepCtx(l.ctx, l.gap()); err != nil {
		return fmt.Errorf("kill loop stopped after %d kills: %w", l.stats.Total, err)
	}
	before := l.stats.Crashpoint
	// Every target is down before any starts armed, so none is left running with
	// the point of the last block.
	for _, p := range l.plan.Targets {
		p.SetEnv(crashpoint.EnvVar, string(point)+"=1")
		if p.Running() {
			if err := killVictim(p, &l.stats); err != nil {
				return err
			}
		} else {
			countCrash(p, &l.stats)
		}
	}
	for _, p := range l.plan.Targets {
		if err := l.startArmed(p); err != nil {
			return err
		}
	}
	for !l.done() && l.stats.Crashpoint-before < blockLen {
		p, err := l.waitAnyExit(point)
		if err != nil {
			return err
		}
		if p.SelfKilled() {
			l.countSelfKill()
		} else {
			l.stats.Unexpected++
		}
		if l.done() {
			break
		}
		if err := l.startArmed(p); err != nil {
			return err
		}
	}
	return nil
}

// startArmed starts p with the environment it was given. A target under load can
// reach its point before it is ready: that start ends in the kill point, which
// counts as a self-kill, and p is started again.
func (l *scheduledLoop) startArmed(p *Process) error {
	for !l.done() {
		err := l.restart(p)
		if err == nil {
			return nil
		}
		if !p.SelfKilled() {
			return err
		}
		l.countSelfKill()
	}
	return nil
}

// waitAnyExit waits until one of the armed targets exits.
func (l *scheduledLoop) waitAnyExit(point crashpoint.Point) (*Process, error) {
	deadline := time.Now().Add(l.plan.PointTimeout)
	for {
		for _, p := range l.plan.Targets {
			if !p.Running() {
				return p, nil
			}
		}
		if err := sleepCtx(l.ctx, 20*time.Millisecond); err != nil {
			return nil, fmt.Errorf("kill loop stopped after %d kills: %w", l.stats.Total, err)
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("kill point %s did not fire in %s on any of %d targets after %d kills: no run reaches it",
				point, l.plan.PointTimeout, len(l.plan.Targets), l.stats.Total)
		}
	}
}
