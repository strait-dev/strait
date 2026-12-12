package main

import (
	"context"
	"fmt"
	"time"
)

const (
	// steadySchedules is how many jobs fire every minute throughout a
	// schedules cell. A cron has a one minute resolution, so a steady cron load
	// is this many schedules due at each minute boundary.
	steadySchedules = 300
	// burstStall is how long a burst may go without a new call before the step
	// is treated as stalled.
	burstStall = 30 * time.Second
)

// schedulesArea is area 6. The burst steps are 1,000, 4,000 and 10,000 schedules
// due at one minute boundary, each on its own boundary, with 300 schedules that
// fire every minute alongside; the steady schedules' lateness at each boundary
// is the steady cron figure.
func schedulesArea() area {
	loads := []float64{1000, 4000, 10000}
	return area{
		Name: "06-schedules", Title: "Schedules: 10,000 due at once and steady cron", Unit: "schedules due at once",
		Kind: kindBurst, Steps: loads, AlwaysLast: true,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			e := c.e
			project, err := e.newProject(ctx)
			if err != nil {
				return nil, err
			}
			total := steadySchedules
			for _, n := range loads {
				total += int(n)
			}
			// The jobs are created first, so the first boundary is far enough
			// ahead for the creation to finish.
			base := time.Now().UTC().Add(90*time.Second + time.Duration(total/60)*time.Second).Truncate(time.Minute).Add(time.Minute)
			specs := make([]jobSpec, 0, total)
			for i := range steadySchedules {
				specs = append(specs, jobSpec{Project: project, Name: fmt.Sprintf("cap-steady-%04d", i), EndpointURL: e.endpoint.url(0, "steady"), Cron: "* * * * *"})
			}
			dues := make([]time.Time, len(loads))
			for k, n := range loads {
				dues[k] = base.Add(time.Duration(k) * time.Minute)
				cron := fmt.Sprintf("%d %d * * *", dues[k].Minute(), dues[k].Hour())
				for i := range int(n) {
					specs = append(specs, jobSpec{Project: project, Name: fmt.Sprintf("cap-burst%d-%05d", k, i), EndpointURL: e.endpoint.url(0, fmt.Sprintf("burst%d", k)), Cron: cron})
				}
			}
			if _, err := e.batchJobs(ctx, project, specs); err != nil {
				return nil, fmt.Errorf("create the scheduled jobs: %w", err)
			}
			if time.Until(dues[0]) < 15*time.Second {
				return nil, fmt.Errorf("creating %d jobs ran past the first due minute", total)
			}
			e.client.spreadAddresses(false)
			k := 0
			return func(ctx context.Context, load float64, _ time.Duration) (stepOut, error) {
				due := dues[k]
				tag := fmt.Sprintf("burst%d", k)
				k++
				var s stepOut
				if time.Until(due) < 5*time.Second {
					return s, fmt.Errorf("the boundary of step %d had passed before the step could start", k-1)
				}
				time.Sleep(max(time.Until(due)-10*time.Second, 0))
				base, err := e.counts(ctx)
				if err != nil {
					return s, err
				}
				end, err := c.window(ctx)
				if err != nil {
					return s, err
				}
				time.Sleep(time.Until(due))
				want := int(load)
				deadline := time.Now().Add(drainTimeout)
				lastN, lastGrowth := 0, time.Now()
				stalled := false
				for ctx.Err() == nil && time.Now().Before(deadline) {
					n := countTag(e.endpoint.snapshot(), tag)
					if n >= want {
						break
					}
					if n != lastN {
						lastN, lastGrowth = n, time.Now()
					} else if time.Since(lastGrowth) > burstStall && time.Since(due) > burstStall {
						stalled = true
						break
					}
					time.Sleep(250 * time.Millisecond)
				}
				calls := e.endpoint.snapshot()
				var late, steady []time.Duration
				var lastArrival time.Time
				for _, cl := range calls {
					switch {
					case cl.Tag == tag:
						late = append(late, cl.Arrived.Sub(due))
						if cl.Arrived.After(lastArrival) {
							lastArrival = cl.Arrived
						}
					case cl.Tag == "steady" && !cl.Arrived.Before(due) && cl.Arrived.Before(due.Add(55*time.Second)):
						steady = append(steady, cl.Arrived.Sub(due))
					}
				}
				s.Accepted, s.Offered = len(late), want
				s.Codes = map[string]int{"200": len(late)}
				s.lat("start", late)
				s.lat("steady", steady)
				s.val("never_started", float64(max(want-len(late), 0)))
				units := want + steadySchedules
				s.Units = units
				finishWait := stepDrain
				if stalled {
					finishWait = 5 * time.Second
					s.notef("the scheduler made no progress for %s with %d of %d schedules unstarted", burstStall, want-len(late), want)
				}
				final, err := e.waitFinished(ctx, base.Finished+units, finishWait)
				if err != nil {
					return s, err
				}
				s.Completed = final.Completed - base.Completed
				s.Unfinished = max(units-s.Completed, 0)
				if !final.LastDone.IsZero() {
					s.UnitsPerSec = rate(s.Completed, final.LastDone.Sub(due))
					s.DrainSecs = max(final.LastDone.Sub(due).Seconds(), 0)
				}
				if s.Unfinished > 0 && len(late) < want {
					s.Unfinished = max(want-len(late), s.Unfinished)
				}
				s.Cost = end(units)
				return s, nil
			}, nil
		},
	}
}

// countTag counts the recorded calls that carry the tag.
func countTag(calls map[string]call, tag string) int {
	n := 0
	for _, c := range calls {
		if c.Tag == tag {
			n++
		}
	}
	return n
}
