package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/leonardomso/tick"
)

// maxInflightOffers bounds the requests a paced load keeps open at once.
const maxInflightOffers = 512

// pace calls fn load times a second for hold, each call on its own goroutine up
// to maxInflightOffers at once, and returns when every call has returned. A
// load below one a second spaces the calls out further. It returns how many
// calls it started and when the first and the last one started. A call that panics ends the
// load with its error.
func pace(ctx context.Context, load float64, hold time.Duration, fn func(i int)) (n int, first, last time.Time, err error) {
	interval := time.Duration(float64(time.Second) / load)
	start := time.Now()
	first = start
	_, err = tick.Run(context.WithoutCancel(ctx), maxInflightOffers, func(group context.Context, g *tick.Group) (tick.None, error) {
		// A worker makes one call and then waits for the next. A new one starts only when none
		// is idle, because starting a task costs more than handing over a call.
		next := make(chan int)
		defer close(next)
		workers := 0
		for i := 0; ctx.Err() == nil && group.Err() == nil; i++ {
			due := start.Add(time.Duration(i) * interval)
			if due.Sub(start) >= hold {
				break
			}
			if wait := time.Until(due); wait > 0 {
				time.Sleep(wait)
			}
			last = time.Now()
			n++
			select {
			case next <- i:
				continue
			default:
			}
			if workers < maxInflightOffers {
				workers++
				g.Go("offer", func(context.Context) (tick.None, error) {
					for call, more := i, true; more; call, more = <-next {
						fn(call)
					}
					return tick.None{}, nil
				})
				continue
			}
			select {
			case next <- i:
			case <-group.Done():
			}
		}
		return tick.None{}, nil
	})
	return n, first, last, err
}

// jobLoad is the step function of an area whose load is job triggers a second
// to the targets.
func (c *cell) jobLoad(targets []target) stepFunc {
	return c.jobLoadSeen(targets, endpointSeen{c.e})
}

// seen says when a run started: when the customer endpoint took its first
// call, or when a gRPC worker received its assignment.
type seen interface {
	waitStarted(ctx context.Context, runIDs []string, timeout time.Duration) int
	startOf(runID string) (time.Time, bool)
}

type endpointSeen struct{ e *env }

func (s endpointSeen) waitStarted(ctx context.Context, ids []string, timeout time.Duration) int {
	return s.e.waitArrivals(ctx, ids, timeout)
}

func (s endpointSeen) startOf(id string) (time.Time, bool) {
	c, ok := s.e.endpoint.arrival(id)
	return c.Arrived, ok
}

// jobLoadSeen is jobLoad with the observer that says when a run started.
func (c *cell) jobLoadSeen(targets []target, obs seen) stepFunc {
	e := c.e
	return func(ctx context.Context, load float64, hold time.Duration) (stepOut, error) {
		var s stepOut
		base, err := e.counts(ctx)
		if err != nil {
			return s, err
		}
		end, err := c.window(ctx)
		if err != nil {
			return s, err
		}
		out := e.attack(targets, int(load), hold, "cap")
		s.applyCodes(out.Codes, out.Requests)
		s.Accepted = len(out.Samples)
		s.Units = len(out.Samples)
		wait := stepDrain + time.Duration(len(out.Samples)/500)*time.Second
		obs.waitStarted(ctx, runIDs(out.Samples), wait)
		final, err := e.waitFinished(ctx, base.Finished+len(out.Samples), wait)
		if err != nil {
			return s, err
		}
		var starts []time.Duration
		missing := 0
		for _, sm := range out.Samples {
			if at, ok := obs.startOf(sm.RunID); ok {
				starts = append(starts, at.Sub(sm.SentAt))
			} else {
				missing++
			}
		}
		s.lat("start", starts)
		s.val("never_started", float64(missing))
		s.val("trigger_api_p99_ms", out.API.P99)
		s.Completed = final.Completed - base.Completed
		s.Unfinished = max(s.Accepted-s.Completed, 0)
		if !final.LastDone.IsZero() {
			s.UnitsPerSec = rate(s.Completed, final.LastDone.Sub(out.Started))
			s.DrainSecs = max(final.LastDone.Sub(out.Ended).Seconds(), 0)
		}
		s.Cost = end(s.Accepted)
		// The stages read the run rows the database stamped, which only v2 has.
		stages := e.startStages
		if _, ok := obs.(endpointSeen); !ok {
			stages = func(ctx context.Context, samples []sample) map[string][]time.Duration {
				return e.workerStages(ctx, samples, obs)
			}
		}
		for name, stage := range stages(ctx, out.Samples) {
			s.lat(name, stage)
		}
		return s, nil
	}
}

// codeOf is the status code a failed call carries, "0" for a transport error.
func codeOf(err error) string {
	if refused, ok := errors.AsType[*statusError](err); ok {
		return strconv.Itoa(refused.Status)
	}
	return "0"
}

// shape is the steps of one workflow an area runs.
type shape func(jobID string) []workflowStep

func stepOf(ref, jobID string, deps ...string) workflowStep {
	return workflowStep{Ref: ref, JobID: jobID, DependsOn: deps, Payload: map[string]any{"step": ref}}
}

func chainShape(n int) shape {
	return func(jobID string) []workflowStep {
		steps := make([]workflowStep, n)
		for i := range n {
			if i == 0 {
				steps[i] = stepOf(stepRef(i), jobID)
				continue
			}
			steps[i] = stepOf(stepRef(i), jobID, stepRef(i-1))
		}
		return steps
	}
}

// diamondShape is a root, two steps that depend on it, and a join on both.
func diamondShape(jobID string) []workflowStep {
	return []workflowStep{
		stepOf("a", jobID),
		stepOf("b", jobID, "a"),
		stepOf("c", jobID, "a"),
		stepOf("d", jobID, "b", "c"),
	}
}

// fiveLevelShape is a 5 level DAG with fan-in at three levels: one root, three
// steps on it, four steps that each depend on two or three of those, two joins
// over the four, and a final step on both.
func fiveLevelShape(jobID string) []workflowStep {
	return []workflowStep{
		stepOf("a", jobID),
		stepOf("b1", jobID, "a"), stepOf("b2", jobID, "a"), stepOf("b3", jobID, "a"),
		stepOf("c1", jobID, "b1", "b2"), stepOf("c2", jobID, "b2", "b3"),
		stepOf("c3", jobID, "b1", "b3"), stepOf("c4", jobID, "b1", "b2", "b3"),
		stepOf("d1", jobID, "c1", "c2"), stepOf("d2", jobID, "c3", "c4"),
		stepOf("e", jobID, "d1", "d2"),
	}
}

// fanShape is a root, children that depend on it, and a join on all of them.
func fanShape(children int) shape {
	return func(jobID string) []workflowStep {
		steps := make([]workflowStep, 0, children+2)
		steps = append(steps, stepOf("root", jobID))
		joinDeps := make([]string, 0, children)
		for i := range children {
			steps = append(steps, stepOf(childRef(i), jobID, "root"))
			joinDeps = append(joinDeps, childRef(i))
		}
		return append(steps, stepOf("join", jobID, joinDeps...))
	}
}

// workflowTimings reads, from the endpoint's calls, how long each run's roots
// waited to start, how long each step waited behind the steps it depends on,
// and how long each run took in all. missing counts steps that never called.
func workflowTimings(calls map[stepKey]call, runs []workflowRun, steps []workflowStep) (start, handoff, total []time.Duration, missing int) {
	for _, run := range runs {
		var done time.Time
		complete := true
		for _, st := range steps {
			c, ok := calls[stepKey{Run: run.Name, Step: st.Ref}]
			if !ok {
				missing++
				complete = false
				continue
			}
			if c.Answered.After(done) {
				done = c.Answered
			}
			if len(st.DependsOn) == 0 {
				start = append(start, c.Arrived.Sub(run.SentAt))
				continue
			}
			var ready time.Time
			for _, dep := range st.DependsOn {
				if d, ok := calls[stepKey{Run: run.Name, Step: dep}]; ok && d.Answered.After(ready) {
					ready = d.Answered
				}
			}
			if !ready.IsZero() {
				handoff = append(handoff, c.Arrived.Sub(ready))
			}
		}
		if complete {
			total = append(total, done.Sub(run.SentAt))
		}
	}
	return start, handoff, total, missing
}

// workflowLoad is the step function of an area whose load is workflow runs a
// second (rate) or workflow runs started together (burst).
func (c *cell) workflowLoad(project, workflowID string, steps []workflowStep, kind loadKind) stepFunc {
	e := c.e
	round := 0
	return func(ctx context.Context, load float64, hold time.Duration) (stepOut, error) {
		round++
		var s stepOut
		base, err := e.counts(ctx)
		if err != nil {
			return s, err
		}
		end, err := c.window(ctx)
		if err != nil {
			return s, err
		}
		var mu sync.Mutex
		var runs []workflowRun
		codes := map[string]int{}
		offer := func(i int) {
			name := fmt.Sprintf("w%02d-%06d", round, i)
			sent := time.Now()
			_, err := e.client.triggerWorkflow(ctx, project, workflowID, map[string]any{"run": name})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				codes[codeOf(err)]++
				return
			}
			codes["201"]++
			runs = append(runs, workflowRun{Name: name, SentAt: sent})
		}
		began := time.Now()
		var offered int
		if kind == kindBurst {
			offered = int(load)
			err = each(ctx, maxInflightOffers, "offer", offered, offer)
		} else {
			offered, _, _, err = pace(ctx, load, hold, offer)
		}
		if err != nil {
			return s, err
		}
		offerEnd := time.Now()
		s.applyCodes(codes, offered)
		s.Accepted = len(runs)
		s.Units = len(runs) * len(steps)
		wait := stepDrain + time.Duration(s.Units/500)*time.Second
		final, err := e.waitFinished(ctx, base.Finished+s.Units, wait)
		if err != nil {
			return s, err
		}
		s.Completed = final.Completed - base.Completed
		s.Unfinished = max(s.Units-s.Completed, 0)
		if !final.LastDone.IsZero() {
			s.UnitsPerSec = rate(s.Completed, final.LastDone.Sub(began))
			s.DrainSecs = max(final.LastDone.Sub(offerEnd).Seconds(), 0)
			if kind == kindBurst {
				s.DrainSecs = final.LastDone.Sub(began).Seconds()
			}
		}
		calls, _ := e.stepCalls()
		start, handoff, total, missing := workflowTimings(calls, runs, steps)
		s.lat("start", start)
		s.lat("handoff", handoff)
		s.lat("total", total)
		s.val("steps_never_started", float64(missing))
		s.val("steps_per_run", float64(len(steps)))
		s.Cost = end(s.Units)
		return s, nil
	}
}

// setupWorkflow creates a project, one job for the steps and the workflow.
func (c *cell) setupWorkflow(ctx context.Context, name string, build shape, parallel int) (project, workflowID string, steps []workflowStep, err error) {
	project, err = c.e.newProject(ctx)
	if err != nil {
		return "", "", nil, err
	}
	jobID, err := c.e.client.createJob(ctx, jobSpec{Project: project, Name: name + "-step", EndpointURL: c.e.endpoint.url(0, "step")})
	if err != nil {
		return "", "", nil, err
	}
	steps = build(jobID)
	workflowID, err = c.e.client.createWorkflow(ctx, project, name, parallel, steps)
	if err != nil {
		return "", "", nil, err
	}
	return project, workflowID, steps, nil
}

// workflowArea builds an area over a workflow shape.
func workflowArea(name, title, unit string, kind loadKind, loads []float64, build shape, parallel int) area {
	return area{
		Name: name, Title: title, Unit: unit, Kind: kind, Steps: loads, KeepBodies: true,
		Warmup: kind == kindRate,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			project, wf, steps, err := c.setupWorkflow(ctx, name, build, parallel)
			if err != nil {
				return nil, err
			}
			return c.workflowLoad(project, wf, steps, kind), nil
		},
	}
}
