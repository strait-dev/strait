package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

const (
	chainSteps     = 50
	chainRuns      = 30
	fanOutChildren = 998
	fanOutRuns     = 3
	// triggerWorkers bounds the goroutines that start workflow runs.
	triggerWorkers = 16
	// triggerAttempts is how many times a refused workflow trigger is tried.
	triggerAttempts = 8
)

// stepKey names a step run on the endpoint: the workflow run the harness
// started (carried in the trigger payload) and the step ref (carried in the
// step payload). The engine merges both into each step's request body.
type stepKey struct {
	Run  string
	Step string
}

// stepBody is what a step run's request body holds that the harness reads.
type stepBody struct {
	Run  string `json:"run"`
	Step string `json:"step"`
}

// stepCalls indexes the endpoint's recorded calls by workflow run and step.
func (e *env) stepCalls() (byStep map[stepKey]call, malformed int) {
	calls := map[stepKey]call{}
	unparsed := 0
	for _, c := range e.endpoint.snapshot() {
		var body stepBody
		if err := json.Unmarshal([]byte(c.Body), &body); err != nil || body.Run == "" || body.Step == "" {
			unparsed++
			continue
		}
		calls[stepKey(body)] = c
	}
	return calls, unparsed
}

// workflowRun is one workflow run the harness started.
type workflowRun struct {
	Name   string
	SentAt time.Time
}

// startWorkflowRuns triggers count runs of a workflow from a bounded pool and
// returns the ones the engine accepted. An error means that the pool itself broke.
func (e *env) startWorkflowRuns(ctx context.Context, project, workflowID, prefix string, count int) (started []workflowRun, refused int, err error) {
	var mu sync.Mutex
	runs := make([]workflowRun, 0, count)
	failed := 0
	err = each(ctx, triggerWorkers, "trigger workflow", count, func(i int) {
		name := fmt.Sprintf("%s%04d", prefix, i)
		sent := time.Now()
		var err error
		// A client told to retry later waits as told, so a burst the
		// server sheds is delayed, not lost.
		for attempt := 0; attempt < triggerAttempts; attempt++ {
			sent = time.Now()
			_, err = e.client.triggerWorkflow(ctx, project, workflowID, map[string]any{"run": name})
			var refused *statusError
			if !errors.As(err, &refused) || refused.Status != http.StatusTooManyRequests {
				break
			}
			select {
			case <-time.After(clampBackoff(refused.RetryAfter)):
			case <-ctx.Done():
				attempt = triggerAttempts
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			failed++
			return
		}
		runs = append(runs, workflowRun{Name: name, SentAt: sent})
	})
	return runs, failed, err
}

// stepRef is the ref of step i of a chain.
func stepRef(i int) string { return fmt.Sprintf("s%03d", i) }

// runChain is scenario c, the chain half: several 50-step sequential
// workflows run at once, and the time between a step answering and the next
// step reaching the endpoint is the completion-to-next-step latency.
func runChain(ctx context.Context, e *env, res *result) error {
	project, err := e.newProject(ctx)
	if err != nil {
		return err
	}
	jobID, err := e.client.createJob(ctx, jobSpec{Project: project, Name: "bench-step", EndpointURL: e.endpoint.url(0, "step")})
	if err != nil {
		return err
	}
	steps := max(e.scale.size(chainSteps), 2)
	chains := e.scale.size(chainRuns)
	definition := make([]workflowStep, steps)
	for i := range steps {
		definition[i] = workflowStep{Ref: stepRef(i), JobID: jobID, Payload: map[string]any{"step": stepRef(i)}}
		if i > 0 {
			definition[i].DependsOn = []string{stepRef(i - 1)}
		}
	}
	workflowID, err := e.client.createWorkflow(ctx, project, "bench-chain", 0, definition)
	if err != nil {
		return err
	}
	res.value("steps_per_chain", float64(steps))
	if err := e.begin(ctx); err != nil {
		return err
	}
	started := time.Now()
	runs, failed, err := e.startWorkflowRuns(ctx, project, workflowID, "chain", chains)
	if err != nil {
		return err
	}
	triggered := time.Now()
	res.Requests, res.Accepted = chains, len(runs)
	res.Codes = map[string]int{"201": len(runs), "0": failed}
	res.TriggersPerSec = rate(len(runs), triggered.Sub(started))
	res.ErrorRate = ratio(failed, chains)
	if len(runs) == 0 {
		return errScenarioFailed
	}

	want := len(runs) * steps
	final, err := e.waitFinished(ctx, want, drainTimeout)
	if err != nil {
		return err
	}
	res.RunsCompleted = final.Completed
	res.RunsNotComplete = max(want-final.Completed, 0)
	if !final.LastDone.IsZero() {
		res.CompletedPerSec = rate(final.Completed, final.LastDone.Sub(started))
		res.DurationSecs = final.LastDone.Sub(started).Seconds()
	}

	calls, unparsed := e.stepCalls()
	var handoff, firstStart, chainTotal []time.Duration
	missing := 0
	for _, run := range runs {
		first, ok := calls[stepKey{Run: run.Name, Step: stepRef(0)}]
		if !ok {
			missing += steps
			continue
		}
		firstStart = append(firstStart, first.Arrived.Sub(run.SentAt))
		prev := first
		complete := true
		for i := 1; i < steps; i++ {
			next, ok := calls[stepKey{Run: run.Name, Step: stepRef(i)}]
			if !ok {
				complete = false
				missing += steps - i
				break
			}
			handoff = append(handoff, next.Arrived.Sub(prev.Answered))
			prev = next
		}
		if complete {
			chainTotal = append(chainTotal, prev.Answered.Sub(run.SentAt))
		}
	}
	res.latency("trigger_to_start", firstStart)
	res.latency("completion_to_next_step", handoff)
	res.latency("chain_total", chainTotal)
	res.value("steps_never_started", float64(missing))
	res.value("step_calls_unparsed", float64(unparsed))
	if missing > 0 {
		res.notef("%d step runs never reached the endpoint", missing)
	}
	return e.end(ctx, res, want)
}

// childRef is the ref of fan-out child i.
func childRef(i int) string { return fmt.Sprintf("c%04d", i) }

// runFanOut is scenario c, the fan-out half: a root step, 998 steps that
// depend on it, and a join step that depends on all of them, which is the
// 1,000-step limit of one workflow. Each run is started alone so its timings
// do not overlap another's.
func runFanOut(ctx context.Context, e *env, res *result) error {
	project, err := e.newProject(ctx)
	if err != nil {
		return err
	}
	jobID, err := e.client.createJob(ctx, jobSpec{Project: project, Name: "bench-fan", EndpointURL: e.endpoint.url(0, "fan")})
	if err != nil {
		return err
	}
	children := max(e.scale.size(fanOutChildren), 1)
	definition := make([]workflowStep, 0, children+2)
	definition = append(definition, workflowStep{Ref: "root", JobID: jobID, Payload: map[string]any{"step": "root"}})
	joinDeps := make([]string, 0, children)
	for i := range children {
		definition = append(definition, workflowStep{Ref: childRef(i), JobID: jobID, DependsOn: []string{"root"}, Payload: map[string]any{"step": childRef(i)}})
		joinDeps = append(joinDeps, childRef(i))
	}
	definition = append(definition, workflowStep{Ref: "join", JobID: jobID, DependsOn: joinDeps, Payload: map[string]any{"step": "join"}})
	stepsPerRun := len(definition)
	workflowID, err := e.client.createWorkflow(ctx, project, "bench-fan", stepsPerRun, definition)
	if err != nil {
		return err
	}
	res.value("steps_per_run", float64(stepsPerRun))
	if err := e.begin(ctx); err != nil {
		return err
	}
	started := time.Now()
	runs := make([]workflowRun, 0, fanOutRuns)
	for i := range fanOutRuns {
		name := fmt.Sprintf("fan%04d", i)
		sent := time.Now()
		if _, err := e.client.triggerWorkflow(ctx, project, workflowID, map[string]any{"run": name}); err != nil {
			return fmt.Errorf("trigger fan-out %d: %w", i, err)
		}
		runs = append(runs, workflowRun{Name: name, SentAt: sent})
		if _, err := e.waitFinished(ctx, (i+1)*stepsPerRun, drainTimeout); err != nil {
			return err
		}
	}
	res.Requests, res.Accepted = len(runs), len(runs)
	res.Codes = map[string]int{"201": len(runs)}

	want := len(runs) * stepsPerRun
	final, err := e.counts(ctx)
	if err != nil {
		return err
	}
	res.RunsCompleted = final.Completed
	res.RunsNotComplete = max(want-final.Completed, 0)
	if !final.LastDone.IsZero() {
		res.CompletedPerSec = rate(final.Completed, final.LastDone.Sub(started))
		res.DurationSecs = final.LastDone.Sub(started).Seconds()
	}

	calls, unparsed := e.stepCalls()
	var rootStart, rootToChild, spread, joinWait, total []time.Duration
	missing := 0
	for _, run := range runs {
		root, okRoot := calls[stepKey{Run: run.Name, Step: "root"}]
		join, okJoin := calls[stepKey{Run: run.Name, Step: "join"}]
		if !okRoot || !okJoin {
			missing++
			continue
		}
		rootStart = append(rootStart, root.Arrived.Sub(run.SentAt))
		var firstChild, lastChild, lastChildAnswered time.Time
		for i := range children {
			c, ok := calls[stepKey{Run: run.Name, Step: childRef(i)}]
			if !ok {
				missing++
				continue
			}
			if firstChild.IsZero() || c.Arrived.Before(firstChild) {
				firstChild = c.Arrived
			}
			if c.Arrived.After(lastChild) {
				lastChild = c.Arrived
			}
			if c.Answered.After(lastChildAnswered) {
				lastChildAnswered = c.Answered
			}
		}
		if firstChild.IsZero() {
			continue
		}
		rootToChild = append(rootToChild, firstChild.Sub(root.Answered))
		spread = append(spread, lastChild.Sub(firstChild))
		joinWait = append(joinWait, join.Arrived.Sub(lastChildAnswered))
		total = append(total, join.Answered.Sub(run.SentAt))
	}
	res.latency("trigger_to_start", rootStart)
	res.latency("root_to_first_child", rootToChild)
	res.latency("child_start_spread", spread)
	res.latency("last_child_to_join", joinWait)
	res.latency("fan_out_total", total)
	res.value("steps_never_started", float64(missing))
	res.value("step_calls_unparsed", float64(unparsed))
	if missing > 0 {
		res.notef("%d step runs never reached the endpoint", missing)
	}
	return e.end(ctx, res, want)
}
