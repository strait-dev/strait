package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/leonardomso/tick"
	"github.com/samber/lo"

	"strait/internal/domain"
)

const (
	// drainTimeout bounds how long a scenario waits for its runs to finish
	// after the load stops.
	drainTimeout = 4 * time.Minute
	// stallWindow is how long a load may go without progress before the
	// scenario treats it as stalled.
	stallWindow = 60 * time.Second
	// jobCreateWorkers is how many job creates run at once during setup.
	jobCreateWorkers = 16
)

// scenario is one measured workload.
type scenario struct {
	Name  string
	Title string
	// Env overrides server settings for this scenario, for both binaries.
	Env map[string]string
	// Rate replaces the offered triggers per second of a scenario that takes one.
	Rate int
	Run  func(ctx context.Context, e *env, res *result) error
}

func allScenarios() []scenario {
	return []scenario{
		{Name: "a-http-fast", Title: "HTTP jobs, 1,000 triggers/s for 2 minutes, fast endpoint", Run: runHTTPFast},
		{Name: "b-tenants", Title: "Same load across 10 projects with concurrency limits", Run: runTenants},
		{Name: "z-idle", Title: "A running server with no load: what the background loops cost on their own", Run: runIdle},
		{Name: "a-http-fast-10", Title: "HTTP jobs at 10 triggers/s, the light end", Rate: 10, Run: runHTTPFast},
		{Name: "a-http-fast-50", Title: "HTTP jobs at 50 triggers/s, the light end", Rate: 50, Run: runHTTPFast},
		{Name: "a-http-fast-100", Title: "HTTP jobs at 100 triggers/s, far below the ceiling", Rate: 100, Run: runHTTPFast},
		{Name: "a-http-fast-500", Title: "HTTP jobs at 500 triggers/s, where the box saturates", Rate: 500, Run: runHTTPFast},
		{Name: "a-http-fast-300", Title: "HTTP jobs at 300 triggers/s, below the ceiling", Rate: 300, Run: runHTTPFast},
		{Name: "a-http-open-300", Title: "HTTP jobs at 300 triggers/s with no enqueue limit on the project", Rate: 300, Env: uncappedEnqueues, Run: runHTTPFast},
		{Name: "a-http-open-600", Title: "Same at 600 triggers/s", Rate: 600, Env: uncappedEnqueues, Run: runHTTPFast},
		{Name: "a-http-open-800", Title: "Same at 800 triggers/s", Rate: 800, Env: uncappedEnqueues, Run: runHTTPFast},
		{Name: "a-http-open-1200", Title: "Same at 1,200 triggers/s", Rate: 1200, Env: uncappedEnqueues, Run: runHTTPFast},
		{Name: "a-http-open-1600", Title: "Same at 1,600 triggers/s", Rate: 1600, Env: uncappedEnqueues, Run: runHTTPFast},
		{Name: "a-http-fast-pool200", Title: "Scenario a with DB_MAX_CONNS=200", Env: map[string]string{"DB_MAX_CONNS": "200"}, Run: runHTTPFast},
		{Name: "a-http-fast-300-pool200", Title: "HTTP jobs at 300 triggers/s with DB_MAX_CONNS=200", Rate: 300, Env: map[string]string{"DB_MAX_CONNS": "200"}, Run: runHTTPFast},
		{Name: "b-tenants-300-pool200", Title: "10 projects with limits at 300 triggers/s with DB_MAX_CONNS=200", Rate: 300, Env: map[string]string{"DB_MAX_CONNS": "200"}, Run: runTenants},
		{Name: "b-tenants-pool200", Title: "Scenario b with DB_MAX_CONNS=200", Env: map[string]string{"DB_MAX_CONNS": "200"}, Run: runTenants},
		{Name: "c-chain", Title: "50-step pipeline chain", Run: runChain},
		{Name: "c-fanout", Title: "1,000-wide pipeline fan-out", Run: runFanOut},
		{Name: "d-schedules", Title: "10,000 schedules due at once", Run: runSchedules},
		{Name: "e-slow", Title: "Slow endpoint (2 s) holding slots while others run", Run: runSlowEndpoint},
		{Name: "g-paths", Title: "300 triggers/s with 200 API reads/s, and a third of the runs calling the API back", Rate: 300, Env: uncappedEnqueues, Run: runPaths},
		{Name: "g-paths-50", Title: "Same at 50 triggers/s", Rate: 50, Env: uncappedEnqueues, Run: runPaths},
		{Name: "g-paths-100", Title: "Same at 100 triggers/s", Rate: 100, Env: uncappedEnqueues, Run: runPaths},
		{Name: "g-paths-500", Title: "Same at 500 triggers/s", Rate: 500, Env: uncappedEnqueues, Run: runPaths},
		{Name: "f-api", Title: "200 concurrent API clients mixing reads and triggers", Run: runAPIMix},
		{Name: "f-api-pool100", Title: "Same, with DB_MAX_CONNS=100", Env: map[string]string{"DB_MAX_CONNS": "100"}, Run: runAPIMix},
		{Name: "f-api-pool200", Title: "Same, with DB_MAX_CONNS=200", Env: map[string]string{"DB_MAX_CONNS": "200"}, Run: runAPIMix},
	}
}

// drainBudget is how long to wait for accepted runs to start and finish: a
// floor, plus time for the runs at a rate far under what the engine does, and
// never more than drainTimeout. A load that was mostly refused has little to
// wait for.
func drainBudget(accepted int) time.Duration {
	return min(drainTimeout, 30*time.Second+time.Duration(accepted/100)*time.Second)
}

func runIDs(samples []sample) []string {
	return lo.Map(samples, func(s sample, _ int) string { return s.RunID })
}

// finishLoad waits for the runs of a load to start and finish, and fills the
// completion and latency figures of res. loadStart and loadEnd bound the load.
func (e *env) finishLoad(ctx context.Context, res *result, samples []sample, loadStart, loadEnd time.Time) error {
	atEnd, err := e.counts(ctx)
	if err != nil {
		return err
	}
	res.value("finished_at_load_end", float64(atEnd.Finished))
	res.value("backlog_at_load_end", float64(max(len(samples)-atEnd.Finished, 0)))
	res.value("completed_during_load_per_sec", rate(atEnd.Completed, loadEnd.Sub(loadStart)))

	ids := runIDs(samples)
	wait := drainBudget(len(samples))
	arrived := e.waitArrivals(ctx, ids, wait)
	final, err := e.waitFinished(ctx, len(samples), wait)
	if err != nil {
		return err
	}
	res.RunsCompleted = final.Completed
	res.RunsNotComplete = max(len(samples)-final.Completed, 0)
	if !final.LastDone.IsZero() {
		res.CompletedPerSec = rate(final.Completed, final.LastDone.Sub(loadStart))
		res.value("drain_secs_after_load", max(final.LastDone.Sub(loadEnd).Seconds(), 0))
	}
	starts, missing := e.triggerToStart(samples)
	res.latency("trigger_to_start", starts)
	for name, stage := range e.startStages(ctx, samples) {
		res.latency(name, stage)
	}
	res.value("never_started", float64(missing))
	if arrived < len(ids) {
		res.notef("%d of %d accepted runs never reached the endpoint within %s of the load ending", len(ids)-arrived, len(ids), wait)
	}
	return e.end(ctx, res, len(samples))
}

// runHTTPFast is scenario a.
func runHTTPFast(ctx context.Context, e *env, res *result) error {
	project, err := e.newProject(ctx)
	if err != nil {
		return err
	}
	jobID, err := e.client.createJob(ctx, jobSpec{Project: project, Name: "bench-fast", EndpointURL: e.endpoint.url(0, "fast")})
	if err != nil {
		return err
	}
	perSecond, duration := e.scale.rate(e.offered(1000)), e.scale.dur(2*time.Minute)
	res.value("offered_per_sec", float64(perSecond))
	if err := e.begin(ctx); err != nil {
		return err
	}
	out := e.attack([]target{{Project: project, JobID: jobID}}, perSecond, duration, "a")
	out.fill(res)
	res.Latencies = map[string]latency{"trigger_api": out.API}
	return e.finishLoad(ctx, res, out.Samples, out.Started, out.Ended)
}

// idleSettle is how long a server runs before the idle window opens, so start
// up work (the first leader election, cache warming, the first retention pass)
// is not counted as the cost of standing still. idleWindow is the window.
const (
	idleSettle = 20 * time.Second
	idleWindow = 60 * time.Second
)

// runIdle measures a server that has a project and a job and nothing to do.
// Its figures are per second, not per run: commits_per_sec and
// statements_per_sec are in Values, and the statement table of a diagnostics
// run names the loop behind each.
func runIdle(ctx context.Context, e *env, res *result) error {
	project, err := e.newProject(ctx)
	if err != nil {
		return err
	}
	if _, err := e.client.createJob(ctx, jobSpec{Project: project, Name: "bench-idle", EndpointURL: e.endpoint.url(0, "fast")}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(e.scale.dur(idleSettle)):
	}
	if err := e.begin(ctx); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(e.scale.dur(idleWindow)):
	}
	return e.end(ctx, res, 0)
}

// runTenants is scenario b: ten projects, one limited job each.
func runTenants(ctx context.Context, e *env, res *result) error {
	const projects = 10
	const limit = 5
	const delay = 20 * time.Millisecond
	targets := make([]target, 0, projects)
	for i := range projects {
		project, err := e.newProject(ctx)
		if err != nil {
			return err
		}
		jobID, err := e.client.createJob(ctx, jobSpec{
			Project: project, Name: fmt.Sprintf("bench-tenant-%02d", i),
			EndpointURL: e.endpoint.url(delay, "tenant"), MaxConcurrency: limit,
		})
		if err != nil {
			return err
		}
		targets = append(targets, target{Project: project, JobID: jobID})
	}
	perSecond, duration := e.scale.rate(e.offered(1000)), e.scale.dur(2*time.Minute)
	res.value("offered_per_sec", float64(perSecond))
	res.value("projects", projects)
	res.value("max_concurrency_per_job", limit)
	res.value("endpoint_delay_ms", float64(delay.Milliseconds()))
	if err := e.begin(ctx); err != nil {
		return err
	}
	out := e.attack(targets, perSecond, duration, "b")
	out.fill(res)
	res.Latencies = map[string]latency{"trigger_api": out.API}
	return e.finishLoad(ctx, res, out.Samples, out.Started, out.Ended)
}

// runSlowEndpoint is scenario e: a job whose endpoint takes 2 s holds its
// slots while a fast job in the same project keeps running.
func runSlowEndpoint(ctx context.Context, e *env, res *result) error {
	project, err := e.newProject(ctx)
	if err != nil {
		return err
	}
	const slowDelay = 2 * time.Second
	slowRate, fastRate := e.scale.rate(50), e.scale.rate(200)
	slowID, err := e.client.createJob(ctx, jobSpec{
		Project: project, Name: "bench-slow", EndpointURL: e.endpoint.url(slowDelay, "slow"),
		MaxConcurrency: slowRate*int(slowDelay.Seconds()) + slowRate, TimeoutSecs: 30,
	})
	if err != nil {
		return err
	}
	fastID, err := e.client.createJob(ctx, jobSpec{Project: project, Name: "bench-fast", EndpointURL: e.endpoint.url(0, "fast")})
	if err != nil {
		return err
	}
	duration := e.scale.dur(time.Minute)
	res.value("slow_per_sec", float64(slowRate))
	res.value("fast_per_sec", float64(fastRate))
	res.value("slow_endpoint_ms", float64(slowDelay.Milliseconds()))
	if err := e.begin(ctx); err != nil {
		return err
	}
	var slow, fast attackOut
	err = together(ctx, "attack",
		func() { slow = e.attack([]target{{Project: project, JobID: slowID}}, slowRate, duration, "e-slow") },
		func() { fast = e.attack([]target{{Project: project, JobID: fastID}}, fastRate, duration, "e-fast") },
	)
	if err != nil {
		return err
	}
	all := append(append([]sample{}, slow.Samples...), fast.Samples...)
	merged := attackOut{
		Samples: all, Requests: slow.Requests + fast.Requests, Started: slow.Started, Ended: slow.Ended,
		Codes: map[string]int{},
	}
	for _, o := range []*attackOut{&slow, &fast} {
		for code, n := range o.Codes {
			merged.Codes[code] += n
		}
	}
	merged.fill(res)
	if err := e.finishLoad(ctx, res, all, merged.Started, merged.Ended); err != nil {
		return err
	}
	fastStarts, _ := e.triggerToStart(fast.Samples)
	slowStarts, _ := e.triggerToStart(slow.Samples)
	res.latency("fast_trigger_to_start", fastStarts)
	res.latency("slow_trigger_to_start", slowStarts)
	slowDone := make([]time.Duration, 0, len(slow.Samples))
	for _, s := range slow.Samples {
		if c, ok := e.endpoint.arrival(s.RunID); ok && !c.Answered.IsZero() {
			slowDone = append(slowDone, c.Answered.Sub(s.SentAt))
		}
	}
	res.latency("slow_trigger_to_answer", slowDone)
	res.value("peak_inflight_at_endpoint", float64(e.endpoint.peak.Load()))
	return nil
}

// batchJobs creates the jobs through the batch route in groups of 50, the
// most a batch accepts.
func (e *env) batchJobs(ctx context.Context, project string, specs []jobSpec) ([]string, error) {
	const group = 50
	ids := make([]string, len(specs))
	err := tick.ForEachIndex(ctx, jobCreateWorkers, "create jobs", (len(specs)+group-1)/group, func(ctx context.Context, i int) error {
		start := i * group
		end := min(start+group, len(specs))
		jobs := lo.Map(specs[start:end], func(s jobSpec, _ int) map[string]any { return s.body() })
		var out struct {
			Results []struct {
				Index int `json:"index"`
				Job   *struct {
					ID string `json:"id"`
				} `json:"job"`
				Error *struct {
					Message string `json:"message"`
				} `json:"error"`
			} `json:"results"`
		}
		_, err := e.client.doSetup(ctx, http.MethodPost, "/v2/jobs/bulk-create", project, map[string]any{"jobs": jobs}, &out)
		if err == nil {
			created, msg := 0, "no detail"
			for _, r := range out.Results {
				switch {
				case r.Job != nil && r.Index >= 0 && r.Index < end-start:
					ids[start+r.Index] = r.Job.ID
					created++
				case r.Error != nil && msg == "no detail":
					msg = r.Error.Message
				}
			}
			if created != end-start {
				err = fmt.Errorf("batch created %d of %d jobs: %s", created, end-start, msg)
			}
		}
		if err != nil {
			return err
		}
		return nil
	})
	return ids, err
}

// scheduledJobs creates the jobs, and the schedule of each in one statement: the scenarios measure the fires of tens
// of thousands of schedules, and the API makes one schedule a call.
func (e *env) scheduledJobs(ctx context.Context, project string, specs []jobSpec) error {
	ids, err := e.batchJobs(ctx, project, specs)
	if err != nil {
		return err
	}
	for i, id := range ids {
		job, err := domain.ParseID(domain.IDPrefixJob, id)
		if err != nil {
			return fmt.Errorf("read the id of job %s: %w", specs[i].Name, err)
		}
		ids[i] = job.String()
	}
	conn, err := pgx.Connect(ctx, adminDSN(e.database))
	if err != nil {
		return fmt.Errorf("connect to seed schedules: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	crons := lo.Map(specs, func(s jobSpec, _ int) string { return s.Cron })
	if _, err := conn.Exec(ctx, statementMarker+` INSERT INTO schedules (project_id, target_kind, target_id, name, cron, next_fire_at)
		SELECT j.project_id, 'job', j.id, 'default', s.cron, now()
		FROM unnest($1::uuid[], $2::text[]) AS s(job_id, cron) JOIN jobs j ON j.id = s.job_id`, ids, crons); err != nil {
		return fmt.Errorf("seed schedules: %w", err)
	}
	return nil
}

// runSchedules is scenario d: every job carries the same daily cron, due at
// one minute boundary.
func runSchedules(ctx context.Context, e *env, res *result) error {
	count := e.scale.size(10000)
	project, err := e.newProject(ctx)
	if err != nil {
		return err
	}
	// The jobs are created first and their cron names a minute far enough
	// ahead for the creation to finish.
	budget := 90*time.Second + time.Duration(count/100)*time.Second
	due := time.Now().UTC().Add(budget).Truncate(time.Minute).Add(time.Minute)
	cron := fmt.Sprintf("%d %d * * *", due.Minute(), due.Hour())
	specs := make([]jobSpec, count)
	for i := range specs {
		specs[i] = jobSpec{Project: project, Name: fmt.Sprintf("bench-sched-%05d", i), EndpointURL: e.endpoint.url(0, "sched"), Cron: cron}
	}
	createStart := time.Now()
	if err := e.scheduledJobs(ctx, project, specs); err != nil {
		return fmt.Errorf("create the scheduled jobs: %w", err)
	}
	res.value("schedules", float64(count))
	res.value("create_secs", time.Since(createStart).Seconds())
	if time.Until(due) < 15*time.Second {
		return fmt.Errorf("%w: creating %d jobs took until %s, too close to the due minute", errScenarioFailed, count, time.Since(createStart))
	}
	// The window opens shortly before the schedules fall due.
	time.Sleep(max(time.Until(due)-10*time.Second, 0))
	if err := e.begin(ctx); err != nil {
		return err
	}
	time.Sleep(time.Until(due))
	// The wait ends when every schedule has called the endpoint, when the
	// timeout passes, or when the calls stop growing for stallWindow after the
	// due minute: a scheduler that has stopped making progress is a result, not
	// a reason to wait the full timeout.
	timeout := drainTimeout + time.Duration(count/50)*time.Second
	deadline := time.Now().Add(timeout)
	lastCount, lastGrowth := int64(0), time.Now()
	stalled := false
	for e.endpoint.total.Load() < int64(count) && time.Now().Before(deadline) && ctx.Err() == nil {
		if n := e.endpoint.total.Load(); n != lastCount {
			lastCount, lastGrowth = n, time.Now()
		} else if time.Since(lastGrowth) > stallWindow && time.Since(due) > stallWindow {
			stalled = true
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	calls := e.endpoint.snapshot()
	lateness := make([]time.Duration, 0, len(calls))
	var last time.Time
	for _, c := range calls {
		lateness = append(lateness, c.Arrived.Sub(due))
		if c.Arrived.After(last) {
			last = c.Arrived
		}
	}
	res.Accepted = len(calls)
	res.DurationSecs = last.Sub(due).Seconds()
	res.TriggersPerSec = rate(len(calls), last.Sub(due))
	res.latency("due_to_start", lateness)
	res.value("never_started", float64(max(count-len(calls), 0)))
	finishWait := drainTimeout
	if stalled {
		finishWait = stallWindow
		res.value("stalled", 1)
		res.notef("the scheduler stopped starting runs with %d of %d schedules still unstarted for %s", count-len(calls), count, stallWindow)
	}
	final, err := e.waitFinished(ctx, count, finishWait)
	if err != nil {
		return err
	}
	res.RunsCompleted = final.Completed
	res.RunsNotComplete = max(count-final.Completed, 0)
	if !final.LastDone.IsZero() {
		res.CompletedPerSec = rate(final.Completed, final.LastDone.Sub(due))
	}
	return e.end(ctx, res, count)
}

// maxClientBackoff caps how long a simulated client waits after a 429, and
// minClientBackoff is the wait when the answer names none.
const (
	maxClientBackoff = time.Second
	minClientBackoff = 100 * time.Millisecond
)

func clampBackoff(retryAfter time.Duration) time.Duration {
	if retryAfter <= 0 {
		return minClientBackoff
	}
	return min(retryAfter, maxClientBackoff)
}

// apiMix is the share of each request kind a client sends.
type apiMix struct {
	TriggerPct int
}

// runAPIMix is scenario f: 200 clients, closed loop.
func runAPIMix(ctx context.Context, e *env, res *result) error {
	const clients = 200
	const projects = 5
	const jobsPerProject = 10
	mix := apiMix{TriggerPct: 30}
	type seed struct {
		project string
		jobs    []string
	}
	seeds := make([]seed, projects)
	for p := range seeds {
		project, err := e.newProject(ctx)
		if err != nil {
			return err
		}
		seeds[p].project = project
		for j := range jobsPerProject {
			id, err := e.client.createJob(ctx, jobSpec{
				Project: seeds[p].project, Name: fmt.Sprintf("bench-api-%d-%02d", p, j), EndpointURL: e.endpoint.url(0, "api"),
			})
			if err != nil {
				return err
			}
			seeds[p].jobs = append(seeds[p].jobs, id)
		}
	}
	// Some runs exist before the clients start, so reads have something to find.
	var seededRuns []string
	for p := range seeds {
		for _, job := range seeds[p].jobs[:3] {
			var id string
			err := retryRefused(ctx, func() error {
				var err error
				id, _, err = e.client.triggerJob(ctx, seeds[p].project, job)
				return err
			})
			if err != nil {
				return err
			}
			seededRuns = append(seededRuns, id)
		}
	}
	e.waitArrivals(ctx, seededRuns, 30*time.Second)

	e.client.spreadAddresses(false)
	duration := e.scale.dur(time.Minute)
	res.value("clients", clients)
	res.value("trigger_share_pct", float64(mix.TriggerPct))
	if err := e.begin(ctx); err != nil {
		return err
	}
	type kind struct {
		name string
		mu   sync.Mutex
		lat  []time.Duration
	}
	kinds := map[string]*kind{
		"trigger": {name: "trigger"}, "get_job": {name: "get_job"}, "list_jobs": {name: "list_jobs"},
		"get_run": {name: "get_run"}, "list_runs": {name: "list_runs"},
	}
	var total, failed, throttled atomic.Int64
	var triggered []sample
	var triggeredMu sync.Mutex
	codes := map[string]int{}
	var codesMu sync.Mutex
	loadCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	started := time.Now()
	err := each(ctx, tick.NoLimit, "client", clients, func(c int) {
		s := seeds[c%projects]
		for i := c; loadCtx.Err() == nil; i++ {
			var k *kind
			var status int
			var err error
			began := time.Now()
			var runID string
			switch pick := (i*7 + c) % 100; {
			case pick < mix.TriggerPct:
				k = kinds["trigger"]
				runID, status, err = e.client.triggerJob(loadCtx, s.project, s.jobs[i%len(s.jobs)])
			case pick < mix.TriggerPct+20:
				k = kinds["get_job"]
				status, err = e.client.do(loadCtx, http.MethodGet, "/v2/jobs/"+s.jobs[i%len(s.jobs)], s.project, nil, nil)
			case pick < mix.TriggerPct+40:
				k = kinds["list_jobs"]
				status, err = e.client.do(loadCtx, http.MethodGet, "/v2/jobs?project_id="+s.project, s.project, nil, nil)
			case pick < mix.TriggerPct+55:
				k = kinds["get_run"]
				status, err = e.client.do(loadCtx, http.MethodGet, runPath(seededRuns[i%len(seededRuns)]), s.project, nil, nil)
			default:
				k = kinds["list_runs"]
				status, err = e.client.do(loadCtx, http.MethodGet, "/v2/runs?project_id="+s.project+"&limit=20", s.project, nil, nil)
			}
			if loadCtx.Err() != nil {
				return
			}
			elapsed := time.Since(began)
			total.Add(1)
			codesMu.Lock()
			codes[strconv.Itoa(status)]++
			codesMu.Unlock()
			if status == http.StatusTooManyRequests {
				throttled.Add(1)
			}
			if err != nil {
				failed.Add(1)
				// A client that is told to retry later waits as told, up to
				// maxClientBackoff, as a real client does.
				var refused *statusError
				if errors.As(err, &refused) && refused.Status == http.StatusTooManyRequests {
					select {
					case <-time.After(clampBackoff(refused.RetryAfter)):
					case <-loadCtx.Done():
						return
					}
				}
				continue
			}
			k.mu.Lock()
			k.lat = append(k.lat, elapsed)
			k.mu.Unlock()
			if runID != "" {
				triggeredMu.Lock()
				triggered = append(triggered, sample{RunID: runID, SentAt: began})
				triggeredMu.Unlock()
			}
		}
	})
	if err != nil {
		return err
	}
	window := time.Since(started)
	res.Requests = int(total.Load())
	res.Codes = codes
	res.Accepted = len(triggered)
	res.DurationSecs = window.Seconds()
	res.TriggersPerSec = rate(len(triggered), window)
	res.ErrorRate = ratio(int(failed.Load()), res.Requests)
	res.Rate429 = ratio(int(throttled.Load()), res.Requests)
	res.value("requests_per_sec", rate(res.Requests, window))
	res.value("goodput_per_sec", rate(res.Requests-int(failed.Load()), window))
	res.value("failed_requests", float64(failed.Load()))
	for name, k := range kinds {
		res.latency("api_"+name, k.lat)
	}
	if err := e.finishLoad(ctx, res, triggered, started, started.Add(window)); err != nil {
		return err
	}
	res.value("peak_inflight_at_endpoint", float64(e.endpoint.peak.Load()))
	return nil
}
