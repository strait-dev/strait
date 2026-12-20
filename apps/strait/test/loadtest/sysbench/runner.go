package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/test/loadtest/diag"
)

// result is one scenario run of one binary, as written to the results
// directory.
type result struct {
	Scenario string `json:"scenario"`
	Binary   string `json:"binary"`
	Round    int    `json:"round"`
	// VCPU is the CPUs of the machine the server ran on, and GeneratorApart says the load came from
	// another one.
	VCPU           int  `json:"vcpu"`
	GeneratorApart bool `json:"generator_apart,omitempty"`
	// Topology is the processes the server was made of, such as api=1,engine=3,gateway=1.
	Topology string `json:"topology,omitempty"`

	DurationSecs float64 `json:"duration_secs"`
	Accepted     int     `json:"accepted"`
	Requests     int     `json:"requests"`
	// Codes counts trigger answers by status code ("0" is a transport error).
	Codes map[string]int `json:"codes"`

	TriggersPerSec  float64 `json:"triggers_per_sec"`
	RunsCompleted   int     `json:"runs_completed"`
	RunsNotComplete int     `json:"runs_not_completed"`
	CompletedPerSec float64 `json:"completed_per_sec"`
	ErrorRate       float64 `json:"error_rate"`
	Rate429         float64 `json:"rate_429"`

	// Latencies holds named samples: trigger_to_start, completion_to_next_step,
	// and per scenario ones.
	Latencies map[string]latency `json:"latencies"`
	// Values holds named numbers a scenario reports.
	Values map[string]float64 `json:"values"`

	StatementsPerRun  float64  `json:"statements_per_run"`
	CommitsPerRun     float64  `json:"commits_per_run"`
	WALBytesPerRun    float64  `json:"wal_bytes_per_run"`
	ServerCPUPerRun   float64  `json:"server_cpu_ms_per_run"`
	PostgresCPUPerRun float64  `json:"postgres_cpu_ms_per_run"`
	ServerCPUPct      float64  `json:"server_cpu_pct_of_one_core"`
	PostgresCPUPct    float64  `json:"postgres_cpu_pct_of_one_core"`
	HarnessCPUPct     float64  `json:"harness_cpu_pct_of_one_core"`
	PeakConnections   int      `json:"peak_connections"`
	AvgConnections    float64  `json:"avg_connections"`
	ServerRSSMB       float64  `json:"server_rss_mb"`
	Duplicates        int64    `json:"duplicate_calls"`
	Notes             []string `json:"notes,omitempty"`
	// Health is the tables and the queue over the measured window.
	Health *healthReport `json:"health,omitempty"`
}

func (r *result) notef(format string, args ...any) {
	r.Notes = append(r.Notes, fmt.Sprintf(format, args...))
}

func (r *result) latency(name string, sample []time.Duration) {
	if r.Latencies == nil {
		r.Latencies = map[string]latency{}
	}
	r.Latencies[name] = summarize(sample)
}

func (r *result) value(name string, v float64) {
	if r.Values == nil {
		r.Values = map[string]float64{}
	}
	r.Values[name] = v
}

// env is what a scenario runs in: one server on a fresh database, the
// endpoint, and the counters.
type env struct {
	infra    *infra
	server   *server
	endpoint *endpoint
	client   *client
	database string
	scale    scale
	// rate is the scenario's own offered rate, or zero for its default.
	rate int

	runsTable string
	// runsFilter leaves pipeline runs out of the counts where they share the table of runs with job runs, so a
	// unit is a job run on every binary.
	runsFilter string
	// warmed is how many runs finished before the load that is measured. counts leaves them out.
	warmed int
	// clockAhead is how far the clock of the database is ahead of the generator's.
	clockAhead  time.Duration
	stateColumn string
	runsConn    *pgx.Conn
	runsMu      sync.Mutex

	beginSnap   dbSnap
	beginAt     time.Time
	beginServer map[string]time.Duration
	beginSelf   time.Duration
	beginBox    cpuReading
	sampler     *connSampler
	health      *healthSampler

	// diagEnv is the diagnostics a run asked for with LOADDIAG_DIR; diagOn is
	// false when it asked for none.
	diagEnv     diag.Env
	diagOn      bool
	diagLabel   string
	diagSession *diag.Session
}

// scale shrinks a scenario for a quick pass.
type scale struct {
	Duration float64
	Rate     float64
	Size     float64
	// Env overrides server settings for every run, after the scenario's own.
	Env map[string]string
	// Topology is the processes each server is made of; empty means one.
	Topology topology
	// TopologyOf and EnvOf are the topology and the settings of one binary, by its label. They win
	// over Topology and Env, and compare two shapes or two settings of one build in turn.
	TopologyOf map[string]topology
	EnvOf      map[string]map[string]string
	// Health is how far each queue health number may rise over a load.
	Health healthLimits
	// Loads replaces the ladder of every rate area of the capacity matrix, when it is not empty.
	Loads []float64
	// DatabaseDelay is added to each round trip to Postgres.
	DatabaseDelay time.Duration
}

func (s scale) topology() topology {
	if len(s.Topology) == 0 {
		return singleProcess
	}
	return s.Topology
}

// of is the scale with what the flags say for one binary.
func (s scale) of(label string) scale {
	if shape, ok := s.TopologyOf[label]; ok {
		s.Topology = shape
	}
	s.Env = mergeSettings(s.Env, s.EnvOf[label])
	return s
}

func (s scale) dur(d time.Duration) time.Duration {
	return max(time.Duration(float64(d)*s.Duration), time.Second)
}

func (s scale) rate(n int) int {
	return max(int(float64(n)*s.Rate), 1)
}

func (s scale) size(n int) int {
	return max(int(float64(n)*s.Size), 1)
}

// connSampler samples the sessions on the database once a second.
type connSampler struct {
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	peak   int
	sum    int
	n      int
}

func (e *env) startSampler(ctx context.Context) *connSampler {
	ctx, cancel := context.WithCancel(ctx)
	s := &connSampler{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n, err := e.infra.connections(ctx, e.database)
				if err != nil {
					continue
				}
				s.mu.Lock()
				s.peak = max(s.peak, n)
				s.sum += n
				s.n++
				s.mu.Unlock()
			}
		}
	}()
	return s
}

func (s *connSampler) stop() (peak int, avg float64) {
	s.cancel()
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.n == 0 {
		return s.peak, 0
	}
	return s.peak, float64(s.sum) / float64(s.n)
}

// begin starts the measured window.
func (e *env) begin(ctx context.Context) error {
	snap, err := e.infra.snapshot(ctx, e.database)
	if err != nil {
		return err
	}
	if e.health, err = startHealthSampler(ctx, adminDSN(e.database), healthEvery); err != nil {
		return err
	}
	e.beginSnap = snap
	e.beginAt = time.Now()
	e.beginServer = e.server.cpu()
	e.beginSelf = selfCPU()
	e.beginBox = serverMachine.cpu()
	e.sampler = e.startSampler(ctx)
	if e.diagOn {
		session, err := e.diagEnv.Start(ctx, adminDSN(e.database), adminDSN("postgres"), e.server.URL)
		if err != nil {
			return fmt.Errorf("start diagnostics: %w", err)
		}
		e.diagSession = session
	}
	return nil
}

// boxBusyValue is the value that says how busy the machine of the server was, boxStolenValue how much of
// it the host gave to other machines, and serverCPUValue with a mode is the one for the processes of
// that mode, in percent of one core.
const (
	boxBusyValue   = "server_box_busy_pct"
	boxStolenValue = "server_box_stolen_pct"
	serverCPUValue = "server_cpu_pct_"
)

// end closes the measured window and fills the resource figures of res.
// runs is how many runs the window created; per-run figures divide by it.
func (e *env) end(ctx context.Context, res *result, runs int) error {
	snap, err := e.infra.snapshot(ctx, e.database)
	if err != nil {
		return err
	}
	wall := time.Since(e.beginAt)
	peak, avg := e.sampler.stop()
	health, healthCommits := e.health.stop(ctx)
	// The counters of the window are the server's work, without what the sampler added to them.
	snap.Commits -= healthCommits
	res.Health = health
	wal, err := e.infra.walBytes(ctx, e.beginSnap.LSN, snap.LSN)
	if err != nil {
		return err
	}
	var serverCPU time.Duration
	for role, used := range e.server.cpu() {
		used -= e.beginServer[role]
		serverCPU += used
		res.value(serverCPUValue+role, 100*used.Seconds()/wall.Seconds())
	}
	box := serverMachine.cpu()
	res.value(boxBusyValue, box.busyPct(e.beginBox))
	res.value(boxStolenValue, box.stolenPct(e.beginBox))
	pgCPU := snap.PostgresCPU - e.beginSnap.PostgresCPU
	harnessCPU := selfCPU() - e.beginSelf
	if e.diagSession != nil {
		report, err := e.diagSession.Stop(ctx, runs)
		e.diagSession = nil
		if err != nil {
			return fmt.Errorf("stop diagnostics: %w", err)
		}
		if _, err := report.WriteFiles(e.diagEnv.Dir, e.diagLabel); err != nil {
			return fmt.Errorf("write diagnostics: %w", err)
		}
	}
	e.writeStatementLog(ctx, res)
	e.outboxDelivery(ctx, res)
	res.PeakConnections, res.AvgConnections = peak, avg
	res.ServerRSSMB = float64(e.server.rssKB()) / 1024
	res.Duplicates = e.endpoint.duplicates.Load()
	res.ServerCPUPct = 100 * serverCPU.Seconds() / wall.Seconds()
	res.PostgresCPUPct = 100 * pgCPU.Seconds() / wall.Seconds()
	res.HarnessCPUPct = 100 * harnessCPU.Seconds() / wall.Seconds()
	// Per second figures stand beside the per run ones, so a window with no
	// runs (an idle server) still reports what it cost.
	res.value("window_secs", wall.Seconds())
	res.value("commits_per_sec", float64(snap.Commits+snap.Rollbacks-e.beginSnap.Commits-e.beginSnap.Rollbacks)/wall.Seconds())
	res.value("statements_per_sec", float64(snap.Statements-e.beginSnap.Statements)/wall.Seconds())
	if runs > 0 {
		n := float64(runs)
		res.StatementsPerRun = float64(snap.Statements-e.beginSnap.Statements) / n
		res.CommitsPerRun = float64(snap.Commits+snap.Rollbacks-e.beginSnap.Commits-e.beginSnap.Rollbacks) / n
		res.WALBytesPerRun = float64(wal) / n
		res.ServerCPUPerRun = serverCPU.Seconds() * 1000 / n
		res.PostgresCPUPerRun = pgCPU.Seconds() * 1000 / n
	}
	return nil
}

// writeStatementLog saves the statement log of the window when
// SYSBENCH_PG_LOG_DIR asks for it.
func (e *env) writeStatementLog(ctx context.Context, res *result) {
	dir := statementLogDir()
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		res.notef("statement log not written: %v", err)
		return
	}
	// Postgres writes its log to stderr, so both streams are the log.
	logs, err := serverMachine.command(ctx, "docker", "logs", "--since", e.beginAt.Format(time.RFC3339Nano), postgresName).CombinedOutput()
	if err != nil {
		res.notef("statement log not read: %v", err)
		return
	}
	if err := os.WriteFile(filepath.Join(dir, e.diagLabel+".pglog"), logs, 0o600); err != nil {
		res.notef("statement log not written: %v", err)
	}
}

// outboxDelivery adds how long the events of the window waited to be published.
// created_at is when the writing transaction began and published_at when the
// relay's pass began, so the figure counts the writer's own time and leaves out
// the pass's: it is for comparing two binaries, not an exact latency. A database
// that cannot be read leaves the figures out.
func (e *env) outboxDelivery(ctx context.Context, res *result) {
	conn, err := pgx.Connect(ctx, adminDSN(e.database))
	if err != nil {
		res.notef("outbox delivery not read: %v", err)
		return
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	var p50, p99 *float64
	err = conn.QueryRow(ctx, statementMarker+`
		SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), percentile_cont(0.99) WITHIN GROUP (ORDER BY ms)
		FROM (SELECT extract(epoch FROM published_at - created_at) * 1000 AS ms
		      FROM event_outbox WHERE published_at IS NOT NULL AND created_at >= $1) delivered`, e.beginAt).Scan(&p50, &p99)
	if err != nil {
		res.notef("outbox delivery not read: %v", err)
		return
	}
	if p50 != nil && p99 != nil {
		res.value("outbox_delivery_p50_ms", *p50)
		res.value("outbox_delivery_p99_ms", *p99)
	}
}

// target is one job a load triggers.
type target struct {
	Project string
	JobID   string
	// Path is the trigger route in place of the job's, such as a workflow's.
	Path string
}

// sample is one trigger that returned a run.
type sample struct {
	RunID  string
	SentAt time.Time
	Target int
}

// attackOut is the outcome of one open-loop trigger load.
type attackOut struct {
	Samples  []sample
	Codes    map[string]int
	Requests int
	Started  time.Time
	Ended    time.Time
	API      latency
	// FirstRefusal is the body of the first answer that was not a success.
	FirstRefusal string
}

// attack triggers the targets round robin at a constant rate for the
// duration and records every answer.
func (e *env) attack(targets []target, perSecond int, duration time.Duration, name string) attackOut {
	var next atomic.Uint64
	bodies := make([][]byte, len(targets))
	headers := make([]http.Header, len(targets))
	// One entry per target and API process, so every target reaches each of them.
	apis := len(e.server.apis)
	urls := make([]string, 0, len(targets)*apis)
	for i, t := range targets {
		bodies[i] = []byte(`{"payload":{"bench":true}}`)
		headers[i] = http.Header{
			"Content-Type":      []string{"application/json"},
			"X-Internal-Secret": []string{internalSecret},
			"X-Project-Id":      []string{t.Project},
		}
	}
	for api := range apis {
		for _, t := range targets {
			path := "/v2/jobs/" + t.JobID + "/trigger"
			if t.Path != "" {
				path = t.Path
			}
			urls = append(urls, e.server.apiURL(api)+path)
		}
	}
	targeter := func(tgt *vegeta.Target) error {
		at := int((next.Add(1) - 1) % uint64(len(urls)))
		i := at % len(targets)
		tgt.Method = http.MethodPost
		tgt.URL = urls[at]
		tgt.Body = bodies[i]
		tgt.Header = headers[i]
		return nil
	}
	workers := uint64(min(max(perSecond/10, 10), 400))
	attacker := vegeta.NewAttacker(
		vegeta.Workers(workers),
		vegeta.MaxWorkers(4000),
		vegeta.Timeout(30*time.Second),
		vegeta.KeepAlive(true),
		vegeta.Connections(4000),
	)
	pacer := vegeta.ConstantPacer{Freq: perSecond, Per: time.Second}
	out := attackOut{Codes: map[string]int{}, Started: time.Now()}
	out.Samples = make([]sample, 0, perSecond*int(duration.Seconds())+16)
	var metrics vegeta.Metrics
	for r := range attacker.Attack(targeter, pacer, duration, name) {
		metrics.Add(r)
		out.Requests++
		out.Codes[strconv.FormatUint(uint64(r.Code), 10)]++
		if r.Code != http.StatusCreated && r.Code != http.StatusOK {
			if out.FirstRefusal == "" {
				out.FirstRefusal = fmt.Sprintf("%d %s", r.Code, truncate(r.Body, 300))
			}
			continue
		}
		var run idResponse
		if err := json.Unmarshal(r.Body, &run); err != nil || run.ID == "" {
			out.Codes["undecodable"]++
			continue
		}
		// The target is not in the answer; the run id is enough to find the
		// job from the endpoint's tag.
		out.Samples = append(out.Samples, sample{RunID: publicid.UUID(run.ID), SentAt: r.Timestamp})
	}
	metrics.Close()
	out.Ended = time.Now()
	out.API = latency{
		N:   out.Requests,
		P50: millis(metrics.Latencies.P50),
		P95: millis(metrics.Latencies.P95),
		P99: millis(metrics.Latencies.P99),
		Max: millis(metrics.Latencies.Max),
	}
	return out
}

// fill copies an attack's counts into res.
func (a attackOut) fill(res *result) {
	res.Requests += a.Requests
	res.Accepted += len(a.Samples)
	if res.Codes == nil {
		res.Codes = map[string]int{}
	}
	for code, n := range a.Codes {
		res.Codes[code] += n
	}
	if a.FirstRefusal != "" {
		res.notef("first refusal: %s", a.FirstRefusal)
	}
	window := a.Ended.Sub(a.Started)
	res.TriggersPerSec = rate(res.Accepted, window)
	res.ErrorRate = ratio(res.Requests-res.Codes["201"]-res.Codes["200"], res.Requests)
	res.Rate429 = ratio(res.Codes["429"], res.Requests)
	res.DurationSecs = window.Seconds()
}

// waitArrivals waits until every run has called the endpoint or the timeout
// passes, and returns how many did.
func (e *env) waitArrivals(ctx context.Context, runIDs []string, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for {
		n := e.endpoint.arrived(runIDs)
		if n >= len(runIDs) || time.Now().After(deadline) || ctx.Err() != nil {
			return n
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// runCounts is the state of the database's runs.
type runCounts struct {
	Total     int
	Finished  int
	Completed int
	FirstDone time.Time
	LastDone  time.Time
}

// counts reads the runs table: runs.state in v2. In v1 job_runs keeps a run's
// first row and the final state goes to job_run_terminal_state, so that table
// holds the finished runs and Total counts only them.
func (e *env) counts(ctx context.Context) (runCounts, error) {
	e.runsMu.Lock()
	defer e.runsMu.Unlock()
	if e.runsConn == nil {
		conn, err := pgx.Connect(ctx, adminDSN(e.database))
		if err != nil {
			return runCounts{}, fmt.Errorf("connect to %s: %w", e.database, err)
		}
		if err := conn.QueryRow(ctx, statementMarker+`
			SELECT table_name, column_name FROM information_schema.columns
			WHERE table_schema = 'public'
			  AND ((table_name = 'runs' AND column_name = 'state')
			    OR (table_name = 'job_run_terminal_state' AND column_name = 'status'))
			ORDER BY table_name DESC LIMIT 1`).Scan(&e.runsTable, &e.stateColumn); err != nil {
			_ = conn.Close(ctx)
			return runCounts{}, fmt.Errorf("find the runs table: %w", err)
		}
		var kinds bool
		if err := conn.QueryRow(ctx, statementMarker+`
			SELECT EXISTS (SELECT 1 FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = 'runs' AND column_name = 'kind')`).Scan(&kinds); err != nil {
			_ = conn.Close(ctx)
			return runCounts{}, fmt.Errorf("find the kind of runs: %w", err)
		}
		if kinds && e.runsTable == "runs" {
			e.runsFilter = ` WHERE kind <> 'pipeline'`
		}
		if serverMachine.remote() {
			if e.clockAhead, err = clockOffset(ctx, conn); err != nil {
				_ = conn.Close(ctx)
				return runCounts{}, err
			}
		}
		e.runsConn = conn
	}
	var c runCounts
	var first, last *time.Time
	err := e.runsConn.QueryRow(ctx, statementMarker+` SELECT count(*)::int,
		count(finished_at)::int,
		count(*) FILTER (WHERE `+e.stateColumn+` = 'completed')::int,
		min(finished_at) FILTER (WHERE `+e.stateColumn+` = 'completed'),
		max(finished_at) FILTER (WHERE `+e.stateColumn+` = 'completed')
		FROM `+e.runsTable+e.runsFilter).Scan(&c.Total, &c.Finished, &c.Completed, &first, &last)
	if err != nil {
		return c, fmt.Errorf("count runs: %w", err)
	}
	c.Total, c.Finished, c.Completed = c.Total-e.warmed, c.Finished-e.warmed, c.Completed-e.warmed
	if first != nil {
		c.FirstDone = *first
	}
	if last != nil {
		c.LastDone = *last
	}
	return c, nil
}

// waitFinished waits until at least want runs are finished, or the timeout
// passes, and returns the last counts.
func (e *env) waitFinished(ctx context.Context, want int, timeout time.Duration) (runCounts, error) {
	deadline := time.Now().Add(timeout)
	for {
		c, err := e.counts(ctx)
		if err != nil {
			return c, err
		}
		if c.Finished >= want || time.Now().After(deadline) {
			return c, nil
		}
		if err := ctx.Err(); err != nil {
			return c, fmt.Errorf("wait for runs to finish: %w", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func (e *env) closeConns(ctx context.Context) {
	e.runsMu.Lock()
	defer e.runsMu.Unlock()
	if e.runsConn != nil {
		_ = e.runsConn.Close(ctx)
		e.runsConn = nil
	}
}

// triggerToStart is the latency from each trigger's send to the endpoint's
// first call, and how many runs never called.
func (e *env) triggerToStart(samples []sample) (delays []time.Duration, unstarted int) {
	out := make([]time.Duration, 0, len(samples))
	missing := 0
	for _, s := range samples {
		c, ok := e.endpoint.arrival(s.RunID)
		if !ok {
			missing++
			continue
		}
		out = append(out, c.Arrived.Sub(s.SentAt))
	}
	return out, missing
}

// startStages splits trigger_to_start at the points the database stamps: the run's insert
// (queued_at) and its claim (started_at). The first stage is the trigger request, the second
// the wait for a claim, the third the dispatch to the endpoint. It returns nothing when the
// runs table has no such columns. The database's stamps are moved to this machine's clock, so the
// stages add up to trigger_to_start.
func (e *env) startStages(ctx context.Context, samples []sample) map[string][]time.Duration {
	if e.runsConn == nil || e.runsTable != "runs" || len(samples) == 0 {
		return nil
	}
	sent := make(map[string]time.Time, len(samples))
	ids := make([]string, 0, len(samples))
	for _, s := range samples {
		sent[s.RunID] = s.SentAt
		ids = append(ids, s.RunID)
	}
	e.runsMu.Lock()
	defer e.runsMu.Unlock()
	rows, err := e.runsConn.Query(ctx, statementMarker+` SELECT id::text, queued_at, started_at FROM runs
		WHERE id = ANY($1::uuid[]) AND queued_at IS NOT NULL AND started_at IS NOT NULL`, ids)
	if err != nil {
		return nil
	}
	defer rows.Close()
	stages := map[string][]time.Duration{}
	for rows.Next() {
		var id string
		var queued, started time.Time
		if err := rows.Scan(&id, &queued, &started); err != nil {
			return nil
		}
		call, ok := e.endpoint.arrival(id)
		if !ok {
			continue
		}
		stages["stage_trigger_to_queued"] = append(stages["stage_trigger_to_queued"], queued.Sub(sent[id])-e.clockAhead)
		stages["stage_queued_to_claimed"] = append(stages["stage_queued_to_claimed"], started.Sub(queued))
		stages["stage_claimed_to_endpoint"] = append(stages["stage_claimed_to_endpoint"], call.Arrived.Sub(started)+e.clockAhead)
	}
	return stages
}

// workerStages splits the time from the claim of a worker-mode run to its assignment on a worker's
// stream. The whole is comparable between an all process and split ones. Of the two parts, the first is
// the engine's choice of a worker and the write of the task row, and the second is the way to the
// stream, which crosses to the gateway in a split deployment.
func (e *env) workerStages(ctx context.Context, samples []sample, obs seen) map[string][]time.Duration {
	if e.runsConn == nil || e.runsTable != "runs" || len(samples) == 0 {
		return nil
	}
	e.runsMu.Lock()
	defer e.runsMu.Unlock()
	rows, err := e.runsConn.Query(ctx, statementMarker+` SELECT r.id::text, r.queued_at, r.started_at, t.assigned_at
		FROM runs r JOIN LATERAL (SELECT assigned_at FROM worker_tasks WHERE run_id = r.id ORDER BY id LIMIT 1) t ON true
		WHERE r.id = ANY($1::uuid[]) AND r.attempt = 1 AND r.queued_at IS NOT NULL AND r.started_at IS NOT NULL`, runIDs(samples))
	if err != nil {
		return nil
	}
	defer rows.Close()
	stages := map[string][]time.Duration{}
	for rows.Next() {
		var id string
		var queued, claimed, written time.Time
		if err := rows.Scan(&id, &queued, &claimed, &written); err != nil {
			return nil
		}
		received, ok := obs.startOf(id)
		if !ok {
			continue
		}
		stages["stage_queued_to_claimed"] = append(stages["stage_queued_to_claimed"], claimed.Sub(queued))
		stages["stage_claimed_to_task_row"] = append(stages["stage_claimed_to_task_row"], written.Sub(claimed))
		stages["stage_task_row_to_stream"] = append(stages["stage_task_row_to_stream"], received.Sub(written)+e.clockAhead)
		stages["stage_claimed_to_stream"] = append(stages["stage_claimed_to_stream"], received.Sub(claimed)+e.clockAhead)
	}
	return stages
}

func (e *env) stop(ctx context.Context) {
	if e.health != nil {
		e.health.cancel()
	}
	e.closeConns(ctx)
	if e.server != nil {
		e.server.stop()
	}
	if e.endpoint != nil {
		e.endpoint.close(ctx)
	}
}

// errScenarioFailed marks a scenario that could not produce a result.
var errScenarioFailed = errors.New("scenario failed")

// newProject registers a project row, which the pipeline engine requires to
// find the project runnable before it starts a run, and returns its public id.
// The insert takes the id as text, whatever column type the schema gives it.
func (e *env) newProject(ctx context.Context) (string, error) {
	newID, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("make a project id: %w", err)
	}
	id := newID.String()
	conn, err := pgx.Connect(ctx, adminDSN(e.database))
	if err != nil {
		return "", fmt.Errorf("connect to seed a project: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	if _, err := conn.Exec(ctx, statementMarker+" INSERT INTO projects (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING", id, "sysbench-"+id[:8]); err != nil {
		return "", fmt.Errorf("seed project %s: %w", id, err)
	}
	return publicid.Encode(domain.IDPrefixProject, id), nil
}

// offered is the offered triggers per second: the scenario's own, else def.
func (e *env) offered(def int) int {
	if e.rate > 0 {
		return e.rate
	}
	return def
}
