package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/leonardomso/tick"
	vegeta "github.com/tsenart/vegeta/v12/lib"
)

// moreAreas are the areas that need their own clients: gRPC workers, events,
// chained jobs, webhook sinks, API reads and server-sent streams.
func moreAreas() []area {
	w100 := workerArea("02-worker-100", "Worker-mode runs over 100 gRPC streams", 100)
	w1000 := workerArea("02-worker-1000", "Worker-mode runs over 1,000 gRPC streams", 1000)
	w1000.Tuned = true
	return []area{
		w100, w1000,
		eventWaitsArea(),
		jobChainArea(),
		webhooksArea(),
		logDrainsArea(),
		apiReadsArea(),
		sseArea("11-sse-1000", "Live updates: 1,000 SSE streams", 1000, 2000, 4000, 8000),
		sseArea("11-sse-10000", "Live updates: 10,000 SSE streams", 10000, 15000, 20000, 25000),
	}
}

// query runs fn on a fresh connection to the cell's database.
func (c *cell) query(ctx context.Context, fn func(conn *pgx.Conn) error) error {
	conn, err := pgx.Connect(ctx, adminDSN(c.e.database))
	if err != nil {
		return fmt.Errorf("connect to %s: %w", c.e.database, err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	return fn(conn)
}

// openCircuits counts the endpoint circuits that are open or half open. A cell
// with one is invalid: its runs park for the circuit's probe cycle and the
// latencies it reports are the circuit's, not the engine's.
func (c *cell) openCircuits(ctx context.Context) (int, error) {
	var n int
	err := c.query(ctx, func(conn *pgx.Conn) error {
		return conn.QueryRow(ctx, statementMarker+` SELECT count(*)::int FROM endpoint_circuit_state WHERE state <> 'closed'`).Scan(&n)
	})
	return n, err
}

// runsTable is the table that holds the runs and their parent link.
func (c *cell) runsTable(ctx context.Context) (string, error) {
	var table string
	err := c.query(ctx, func(conn *pgx.Conn) error {
		return conn.QueryRow(ctx, statementMarker+`
			SELECT table_name FROM information_schema.columns
			WHERE table_schema = 'public' AND column_name = 'parent_run_id' AND table_name IN ('runs', 'job_runs')
			ORDER BY table_name DESC LIMIT 1`).Scan(&table)
	})
	return table, err
}

// parkers is how many pipeline triggers an event batch keeps in flight while it
// parks its runs.
const parkers = 16

// eventWaitsArea is area 7: N pipeline runs wait on one event, which is sent
// until all of them are resumed, once for each 1,000. A step is one batch of N waiting runs.
func eventWaitsArea() area {
	return area{
		Name: "07-event-waits", Title: "Event send that resumes N waiting runs", Unit: "waiting runs resumed by one event",
		Kind: kindBurst, Steps: []float64{100, 300, 1000, 1500, 2000, 3000, 5000, 8000, 12000, 16000, 24000}, KeepBodies: true, Budget: 30 * time.Second,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			project, err := c.e.newProject(ctx)
			if err != nil {
				return nil, err
			}
			jobID, err := c.e.client.createJob(ctx, jobSpec{Project: project, Name: "cap-event-after", EndpointURL: c.e.endpoint.url(0, "after")})
			if err != nil {
				return nil, err
			}
			round := 0
			return func(ctx context.Context, load float64, _ time.Duration) (stepOut, error) {
				round++
				return c.resumeBatch(ctx, project, jobID, round, int(load))
			}, nil
		},
	}
}

// resumeBatch parks n pipeline runs on an event, sends the event and measures
// how long each run's next step took to start.
func (c *cell) resumeBatch(ctx context.Context, project, jobID string, round, n int) (stepOut, error) {
	var s stepOut
	e := c.e
	key := fmt.Sprintf("cap-ev-%02d", round)
	steps := []pipelineStep{
		{Ref: "wait", StepType: "wait_for_event", EventKey: key + "-{{run}}", EventTimeoutSecs: 900},
		{Ref: "after", JobID: jobID, DependsOn: []string{"wait"}, Payload: map[string]any{"step": "after"}},
	}
	pipelineID, err := e.client.createPipeline(ctx, project, key, 0, steps)
	if err != nil {
		return s, err
	}
	base, err := e.counts(ctx)
	if err != nil {
		return s, err
	}
	var mu sync.Mutex
	var runs []pipelineRun
	codes := map[string]int{}
	var firstRefusal string
	// Parking the runs is setup, not the measured load: it is spread over a few
	// callers and a refused trigger waits and goes again, so admission control
	// shedding a 100-wide burst does not shrink the batch.
	err = each(ctx, parkers, "park a run", n, func(i int) {
		name := fmt.Sprintf("w%02d-%06d", round, i)
		sent := time.Now()
		err := retryRefused(ctx, func() error {
			_, err := e.client.triggerPipeline(ctx, project, pipelineID, map[string]any{"run": name})
			return err
		})
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			codes[codeOf(err)]++
			if firstRefusal == "" {
				firstRefusal = err.Error()
			}
			return
		}
		codes["201"]++
		runs = append(runs, pipelineRun{Name: name, SentAt: sent})
	})
	if err != nil {
		return s, err
	}
	if firstRefusal != "" {
		s.notef("first refusal: %s", firstRefusal)
	}
	s.applyCodes(codes, n)
	s.Accepted = len(runs)

	// The batch is parked when every run has its wait recorded.
	parked := 0
	deadline := time.Now().Add(60 * time.Second)
	for parked < s.Accepted && time.Now().Before(deadline) && ctx.Err() == nil {
		if err := c.query(ctx, func(conn *pgx.Conn) error {
			return conn.QueryRow(ctx, statementMarker+` SELECT count(*)::int FROM event_triggers WHERE event_key LIKE $1 AND status = 'waiting'`, key+"%").Scan(&parked)
		}); err != nil {
			return s, err
		}
		time.Sleep(250 * time.Millisecond)
	}
	s.val("parked", float64(parked))

	end, err := c.window(ctx)
	if err != nil {
		return s, err
	}
	sent := time.Now()
	resolved, sends, sendErr := sendUntilResolved(parked, func() (int, error) {
		var answer struct {
			Resolved int `json:"resolved"`
		}
		_, err := e.client.do(ctx, http.MethodPost, "/v1/events/prefix/"+key+"/send", project, map[string]any{"payload": map[string]any{"go": true}}, &answer)
		return answer.Resolved, err
	})
	s.val("send_ms", millis(time.Since(sent)))
	s.val("sends", float64(sends))
	s.val("resolved", float64(resolved))
	if sendErr != nil {
		s.notef("send %d: %v", sends, sendErr)
	}
	s.Units = s.Accepted
	wait := stepDrain + time.Duration(s.Units/200)*time.Second
	final, err := e.waitFinished(ctx, base.Finished+s.Units, wait)
	if err != nil {
		return s, err
	}
	s.Completed = final.Completed - base.Completed
	s.Unfinished = max(s.Units-s.Completed, 0)
	if !final.LastDone.IsZero() {
		s.DrainSecs = max(final.LastDone.Sub(sent).Seconds(), 0)
		s.UnitsPerSec = rate(s.Completed, final.LastDone.Sub(sent))
	}
	calls, _ := e.stepCalls()
	var resume []time.Duration
	for _, run := range runs {
		if call, ok := calls[stepKey{Run: run.Name, Step: "after"}]; ok {
			resume = append(resume, call.Arrived.Sub(sent))
		}
	}
	s.lat("resume", resume)
	s.val("never_resumed", float64(len(runs)-len(resume)))
	s.Cost = end(s.Units)
	return s, nil
}

// sendUntilResolved sends an event until want waits are resolved. One request
// resolves at most 1,000 waits and its answer does not say that more are left, so
// a larger batch takes several. A send that resolves none ends it: what is left
// shows as unfinished runs.
func sendUntilResolved(want int, send func() (int, error)) (resolved, sends int, err error) {
	for resolved < want {
		n, err := send()
		sends++
		if err != nil {
			return resolved, sends, err
		}
		if n == 0 {
			break
		}
		resolved += n
	}
	return resolved, sends, nil
}

// jobChainArea is area 8: a job whose completion triggers a second job. Load is
// first jobs a second; each trigger makes two runs.
func jobChainArea() area {
	return area{
		Name: "08-job-chaining", Title: "Job chaining: a completed job triggers the next", Unit: "chains/s", Kind: kindRate,
		Steps: []float64{25, 50, 75, 100, 150, 200, 300, 400, 600, 800}, Tuned: true, Warmup: true,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			project, err := c.e.newProject(ctx)
			if err != nil {
				return nil, err
			}
			if _, err := c.e.client.createJob(ctx, jobSpec{Project: project, Name: "cap-chain-b", EndpointURL: c.e.endpoint.url(0, "b")}); err != nil {
				return nil, err
			}
			first, err := c.e.client.createJob(ctx, jobSpec{Project: project, Name: "cap-chain-a", EndpointURL: c.e.endpoint.url(0, "a"), OnComplete: "cap-chain-b"})
			if err != nil {
				return nil, err
			}
			c.e.client.spreadAddresses(false)
			return c.chainLoad([]target{{Project: project, JobID: first}}), nil
		},
	}
}

// chainLoad triggers the first jobs and measures how long each chained run
// waited behind the run that triggered it.
func (c *cell) chainLoad(targets []target) stepFunc {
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
		s.Units = 2 * s.Accepted
		wait := stepDrain + time.Duration(s.Units/500)*time.Second
		e.waitArrivals(ctx, runIDs(out.Samples), wait)
		final, err := e.waitFinished(ctx, base.Finished+s.Units, wait)
		if err != nil {
			return s, err
		}
		var starts, handoff []time.Duration
		for _, sm := range out.Samples {
			if call, ok := e.endpoint.arrival(sm.RunID); ok {
				starts = append(starts, call.Arrived.Sub(sm.SentAt))
			}
		}
		table, err := c.runsTable(ctx)
		if err != nil {
			return s, err
		}
		children := 0
		err = c.query(ctx, func(conn *pgx.Conn) error {
			rows, err := conn.Query(ctx, statementMarker+` SELECT id::text, parent_run_id::text FROM `+table+` WHERE parent_run_id IS NOT NULL`)
			if err != nil {
				return fmt.Errorf("read chained runs: %w", err)
			}
			defer rows.Close()
			for rows.Next() {
				var id, parent string
				if err := rows.Scan(&id, &parent); err != nil {
					return fmt.Errorf("scan chained run: %w", err)
				}
				children++
				child, okChild := e.endpoint.arrival(id)
				first, okParent := e.endpoint.arrival(parent)
				if okChild && okParent {
					handoff = append(handoff, child.Arrived.Sub(first.Answered))
				}
			}
			return rows.Err()
		})
		if err != nil {
			return s, err
		}
		s.lat("start", starts)
		s.lat("handoff", handoff)
		s.val("chained_runs", float64(children))
		s.Completed = final.Completed - base.Completed
		s.Unfinished = max(s.Units-s.Completed, 0)
		if !final.LastDone.IsZero() {
			s.UnitsPerSec = rate(s.Completed, final.LastDone.Sub(out.Started))
			s.DrainSecs = max(final.LastDone.Sub(out.Ended).Seconds(), 0)
		}
		s.Cost = end(s.Units)
		return s, nil
	}
}

var runIDPattern = regexp.MustCompile(`"run_id"\s*:\s*"([^"]+)"`)

// sink is a webhook receiver that records when the first delivery for each run
// arrived.
type sink struct {
	URL string

	srv *http.Server
	mu  sync.Mutex
	at  map[string]time.Time
}

func startSink() (*sink, error) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", net.JoinHostPort(serverMachine.Self, "0"))
	if err != nil {
		return nil, fmt.Errorf("listen for the webhook sink: %w", err)
	}
	s := &sink{URL: "http://" + l.Addr().String(), at: make(map[string]time.Time, 1<<14)}
	s.srv = &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second}
	serve("the webhook sink", s.srv, l)
	return s, nil
}

func (s *sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	arrived := time.Now()
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if m := runIDPattern.FindSubmatch(body); m != nil {
		s.mu.Lock()
		if _, dup := s.at[string(m[1])]; !dup {
			s.at[string(m[1])] = arrived
		}
		s.mu.Unlock()
	}
	w.WriteHeader(http.StatusOK)
}

func (s *sink) close(ctx context.Context) { _ = s.srv.Shutdown(ctx) }

func (s *sink) arrival(runID string) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.at[runID]
	return t, ok
}

func (s *sink) count(ids []string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, id := range ids {
		if _, ok := s.at[id]; ok {
			n++
		}
	}
	return n
}

// webhooksArea is the webhook half of area 9: a subscription on run.completed
// and a receiver, measured from the customer's answer to the first attempt.
func webhooksArea() area {
	return area{
		Name: "09-webhooks", Title: "Webhook deliveries: run completed to first attempt", Unit: "triggers/s", Kind: kindRate,
		Steps: []float64{25, 50, 75, 100, 150, 200, 300, 400, 600, 800, 1200}, Warmup: true,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			project, err := c.e.newProject(ctx)
			if err != nil {
				return nil, err
			}
			jobID, err := c.e.client.createJob(ctx, jobSpec{Project: project, Name: "cap-webhook", EndpointURL: c.e.endpoint.url(0, "wh")})
			if err != nil {
				return nil, err
			}
			receiver, err := startSink()
			if err != nil {
				return nil, err
			}
			c.cleanup = append(c.cleanup, func() { receiver.close(context.Background()) })
			if _, err := c.e.client.doSetup(ctx, http.MethodPost, "/v1/webhooks/subscriptions", project, map[string]any{
				"project_id": project, "webhook_url": receiver.URL, "event_types": []string{"run.completed"},
			}, nil); err != nil {
				return nil, fmt.Errorf("create the webhook subscription: %w", err)
			}
			c.e.client.spreadAddresses(false)
			return c.deliveryLoad([]target{{Project: project, JobID: jobID}}, receiver), nil
		},
	}
}

func (c *cell) deliveryLoad(targets []target, receiver *sink) stepFunc {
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
		s.Units = s.Accepted
		ids := runIDs(out.Samples)
		wait := stepDrain + time.Duration(s.Units/500)*time.Second
		e.waitArrivals(ctx, ids, wait)
		final, err := e.waitFinished(ctx, base.Finished+s.Units, wait)
		if err != nil {
			return s, err
		}
		for deadline := time.Now().Add(wait); receiver.count(ids) < len(ids) && time.Now().Before(deadline) && ctx.Err() == nil; {
			time.Sleep(200 * time.Millisecond)
		}
		var starts, delivery []time.Duration
		var lastDelivery time.Time
		for _, sm := range out.Samples {
			call, ok := e.endpoint.arrival(sm.RunID)
			if !ok {
				continue
			}
			starts = append(starts, call.Arrived.Sub(sm.SentAt))
			if at, ok := receiver.arrival(sm.RunID); ok {
				delivery = append(delivery, at.Sub(call.Answered))
				if at.After(lastDelivery) {
					lastDelivery = at
				}
			}
		}
		s.lat("start", starts)
		s.lat("delivery", delivery)
		s.val("deliveries_missing", float64(len(ids)-len(delivery)))
		s.Completed = final.Completed - base.Completed
		// A run counts as unfinished when its delivery never arrived.
		s.Unfinished = max(s.Accepted-min(s.Completed, len(delivery)), 0)
		if !final.LastDone.IsZero() {
			s.UnitsPerSec = rate(s.Completed, final.LastDone.Sub(out.Started))
			s.DrainSecs = max(lastDelivery.Sub(out.Ended).Seconds(), 0)
		}
		s.Cost = end(s.Units)
		return s, nil
	}
}

// logDrainsArea is the log drain half of area 9. A drain refuses a loopback
// receiver in every revision, so it cannot be measured on one box.
func logDrainsArea() area {
	return area{
		Name: "09-log-drains", Title: "Log drain deliveries", Unit: "triggers/s", Kind: kindRate,
		Needs: func(string) string {
			return "log drains refuse loopback receivers in every revision, and the box has no second host to receive them"
		},
	}
}

// readRoutes are the routes the read load spreads over, with the name of the
// latency each reports.
var readRoutes = []struct{ name, path string }{
	{"runs_list", "/v1/runs?limit=50"},
	{"run_detail", ""},
	{"stats", "/v1/stats"},
	{"dashboard", "/v1/analytics/performance"},
}

// apiReadsArea is area 10: run list, run detail, stats and the performance
// dashboard read at a rising rate over a project that already has runs.
func apiReadsArea() area {
	return area{
		Name: "10-api-reads", Title: "API reads under load: run list, run detail, dashboard", Unit: "reads/s", Kind: kindRate,
		Steps: []float64{100, 200, 400, 800, 1600, 3200}, Warmup: true,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			project, err := c.e.newProject(ctx)
			if err != nil {
				return nil, err
			}
			jobID, err := c.e.client.createJob(ctx, jobSpec{Project: project, Name: "cap-reads", EndpointURL: c.e.endpoint.url(0, "rd")})
			if err != nil {
				return nil, err
			}
			c.e.client.spreadAddresses(false)
			var seed attackOut
			for range 3 {
				seed = c.e.attack([]target{{Project: project, JobID: jobID}}, 200, 15*time.Second, "seed")
				if len(seed.Samples) >= 100 {
					break
				}
				time.Sleep(5 * time.Second)
			}
			if len(seed.Samples) < 100 {
				return nil, fmt.Errorf("seed the project: only %d runs accepted", len(seed.Samples))
			}
			if _, err := c.e.waitFinished(ctx, len(seed.Samples), 60*time.Second); err != nil {
				return nil, err
			}
			c.values["seed_runs"] = float64(len(seed.Samples))
			return c.readLoad(project, runIDs(seed.Samples)), nil
		},
	}
}

func (c *cell) readLoad(project string, runs []string) stepFunc {
	e := c.e
	urls := make([]string, 0, len(readRoutes)*8)
	for i := range 8 {
		for _, r := range readRoutes {
			path := r.path
			if path == "" {
				path = "/v1/runs/" + runs[(i*37)%len(runs)]
			}
			urls = append(urls, e.server.apiURL(i)+path)
		}
	}
	return func(ctx context.Context, load float64, hold time.Duration) (stepOut, error) {
		var s stepOut
		end, err := c.window(ctx)
		if err != nil {
			return s, err
		}
		var next atomic.Uint64
		header := http.Header{"X-Internal-Secret": []string{internalSecret}, "X-Project-Id": []string{project}}
		targeter := func(t *vegeta.Target) error {
			t.Method = http.MethodGet
			t.URL = urls[(next.Add(1)-1)%uint64(len(urls))]
			t.Header = header
			return nil
		}
		attacker := vegeta.NewAttacker(vegeta.Workers(uint64(min(max(int(load)/10, 10), 400))), vegeta.MaxWorkers(4000),
			vegeta.Timeout(30*time.Second), vegeta.KeepAlive(true), vegeta.Connections(4000))
		codes := map[string]int{}
		perRoute := map[string][]time.Duration{}
		var all []time.Duration
		requests := 0
		for r := range attacker.Attack(targeter, vegeta.ConstantPacer{Freq: int(load), Per: time.Second}, hold, "reads") {
			requests++
			codes[strconv.FormatUint(uint64(r.Code), 10)]++
			if r.Code != http.StatusOK {
				continue
			}
			all = append(all, r.Latency)
			name := routeName(r.URL)
			perRoute[name] = append(perRoute[name], r.Latency)
		}
		s.applyCodes(codes, requests)
		s.Accepted = codes["200"]
		s.Units = s.Accepted
		s.Completed = s.Accepted
		s.UnitsPerSec = rate(s.Accepted, hold)
		s.lat("read", all)
		for name, sample := range perRoute {
			s.lat("read_"+name, sample)
		}
		s.Cost = end(s.Units)
		return s, nil
	}
}

func routeName(url string) string {
	switch {
	case strings.Contains(url, "/v1/runs?"):
		return "runs_list"
	case strings.Contains(url, "/v1/runs/"):
		return "run_detail"
	case strings.HasSuffix(url, "/v1/stats"):
		return "stats"
	default:
		return "dashboard"
	}
}

// sseArea is area 11: server-sent streams open together, as many as the step. The
// runs wait on a slow endpoint so every stream is open before its run ends,
// and a stream's figure is how long after its run ended the event arrived.
func sseArea(name, title string, streams ...float64) area {
	return area{
		Name: name, Title: title, Unit: "streams open together", Kind: kindBurst, Steps: streams,
		Budget: 60 * time.Second,
		Env: map[string]string{
			"SSE_MAX_CONNS":             "30000",
			"SSE_MAX_CONNS_PER_PROJECT": "30000",
		},
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			project, err := c.e.newProject(ctx)
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, load float64, _ time.Duration) (stepOut, error) {
				return c.streamBatch(ctx, project, int(load))
			}, nil
		},
	}
}

// streamResult is what one SSE connection saw.
type streamResult struct {
	status   int
	opened   time.Time
	terminal time.Time
	err      error
	// refusal is the start of the body of a refused open.
	refusal string
}

const (
	// dialsAtOnce bounds how many streams are being opened at one moment, so the
	// listen queue is not what a step measures.
	dialsAtOnce = 256
	// streamRuns is how many runs the streams of a step watch; each carries
	// streams/streamRuns of them, like a run many people have open.
	streamRuns = 10
	// openAttempts is how many times a refused open is tried again. An open reads
	// the run from the database, so a pool that is busy answers 429 and asks the
	// client to come back.
	openAttempts = 30
)

// streamBatch opens n streams over a few runs that are held by a slow endpoint,
// then lets the runs end and measures how long after a run ended each of its
// streams got the event. Holding the streams on a few runs keeps the executor
// out of the figure: it is the cost of the open connections and their fan-out.
func (c *cell) streamBatch(ctx context.Context, project string, n int) (stepOut, error) {
	var s stepOut
	e := c.e
	hold := 40*time.Second + time.Duration(n/500)*time.Second
	jobID, err := e.client.createJob(ctx, jobSpec{
		Project: project, Name: fmt.Sprintf("cap-sse-%d", n), TimeoutSecs: 600,
		EndpointURL: e.endpoint.url(hold, "sse"),
	})
	if err != nil {
		return s, err
	}
	e.client.spreadAddresses(false)
	base, err := e.counts(ctx)
	if err != nil {
		return s, err
	}
	end, err := c.window(ctx)
	if err != nil {
		return s, err
	}
	var runs []string
	for range streamRuns {
		var id string
		err := retryRefused(ctx, func() error {
			var terr error
			id, _, terr = e.client.triggerJob(ctx, project, jobID)
			return terr
		})
		if err != nil {
			return s, fmt.Errorf("trigger a watched run: %w", err)
		}
		runs = append(runs, id)
	}
	s.Accepted = len(runs)

	httpClient := &http.Client{Transport: &http.Transport{MaxIdleConns: 0, MaxConnsPerHost: 0, DisableCompression: true}}
	defer httpClient.CloseIdleConnections()
	results := make([]streamResult, n)
	var retries atomic.Int64
	sem := make(chan struct{}, dialsAtOnce)
	streamCtx, cancel := context.WithTimeout(ctx, hold+90*time.Second)
	defer cancel()
	opening := time.Now()
	watch := func(i int) {
		url := e.server.apiURL(i) + "/v1/runs/" + runs[i%len(runs)] + "/stream"
		for range openAttempts {
			results[i] = readStream(streamCtx, httpClient, url, project, sem)
			if results[i].status != http.StatusTooManyRequests || streamCtx.Err() != nil {
				return
			}
			retries.Add(1)
			select {
			case <-time.After(time.Second):
			case <-streamCtx.Done():
				return
			}
		}
	}
	// One goroutine per stream is the shape of the load: each is a client
	// holding a connection open.
	open := tick.Open(context.WithoutCancel(ctx), tick.NoLimit)
	for i := range n {
		open.Go("stream", func(context.Context) (tick.None, error) {
			watch(i)
			return tick.None{}, nil
		})
	}
	final, err := e.waitFinished(ctx, base.Finished+len(runs), hold+60*time.Second)
	if err != nil {
		cancel()
		return s, errors.Join(err, open.Close(context.WithoutCancel(ctx)))
	}
	finishedAt := time.Now()
	window, closeWindow := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
	defer closeWindow()
	err = open.Drain(window)
	if _, unfinished := errors.AsType[*tick.UnfinishedError](err); unfinished {
		cancel()
		err = open.Close(context.WithoutCancel(ctx))
	}
	if err != nil {
		return s, fmt.Errorf("streams: %w", err)
	}

	var lat []time.Duration
	var openedLast, lastEvent time.Time
	codes := map[string]int{}
	var refusal string
	var broken error
	opened, early, terminal := 0, 0, 0
	for i, r := range results {
		if broken == nil {
			broken = r.err
		}
		if r.status == 0 {
			codes["0"]++
			continue
		}
		codes[strconv.Itoa(r.status)]++
		if r.status != http.StatusOK {
			if refusal == "" {
				refusal = r.refusal
			}
			continue
		}
		opened++
		if r.opened.After(openedLast) {
			openedLast = r.opened
		}
		call, ok := e.endpoint.arrival(runs[i%len(runs)]) //nolint:nilaway // runs holds streamRuns ids, since a failed trigger returns above
		if !r.terminal.IsZero() {
			terminal++
			if r.terminal.After(lastEvent) {
				lastEvent = r.terminal
			}
		}
		if ok && !call.Answered.IsZero() && r.opened.Before(call.Answered) {
			early++
			if !r.terminal.IsZero() {
				lat = append(lat, r.terminal.Sub(call.Answered))
			}
		}
	}
	s.applyCodes(codes, len(results))
	if refusal != "" {
		s.notef("first refused open: %s", refusal)
	}
	if broken != nil {
		s.notef("first broken stream: %v", broken)
	}
	s.lat("stream", lat)
	s.val("streams_opened", float64(opened))
	s.val("streams_open_before_run_ended", float64(early))
	s.val("streams_with_terminal_event", float64(terminal))
	s.val("open_retries", float64(retries.Load()))
	s.val("open_secs", openedLast.Sub(opening).Seconds())
	s.val("server_rss_mb", float64(e.server.rssKB())/1024)
	s.Units = n
	s.Completed = terminal
	s.Unfinished = max(n-terminal, 0) + max(len(runs)-(final.Completed-base.Completed), 0)
	if !lastEvent.IsZero() {
		s.DrainSecs = max(lastEvent.Sub(finishedAt).Seconds(), 0)
		s.UnitsPerSec = rate(terminal, lastEvent.Sub(opening))
	}
	s.Cost = end(s.Units)
	return s, nil
}

// readStream opens one stream and reads it until an event says the run
// completed, the server closes it, or the context ends.
func readStream(ctx context.Context, client *http.Client, url, project string, sem chan struct{}) streamResult {
	var r streamResult
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		r.err = err
		return r
	}
	req.Header.Set("X-Internal-Secret", internalSecret)
	req.Header.Set("X-Project-Id", project)
	req.Header.Set("Accept", "text/event-stream")
	sem <- struct{}{}
	resp, err := client.Do(req)
	<-sem
	if err != nil {
		r.err = err
		return r
	}
	defer resp.Body.Close()
	r.status = resp.StatusCode
	r.opened = time.Now()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		r.refusal = fmt.Sprintf("%d %s", resp.StatusCode, body)
		return r
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 4096), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data:") && strings.Contains(line, "completed") {
			r.terminal = time.Now()
			return r
		}
	}
	r.err = sc.Err()
	return r
}
