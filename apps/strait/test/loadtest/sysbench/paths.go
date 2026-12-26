package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/domain"
	"strait/internal/publicid"
)

// The paths scenario loads triggers, reads of the API and calls of running runs at once, each
// at a rate of its own, so it shows what one path takes from another.

const (
	// pathsReadsPerSec is the run details and run lists asked for each second, half of each.
	pathsReadsPerSec = 200
	// pathsSDKEvery sends one trigger of this many to a job whose runs call the API back:
	// a heartbeat, a checkpoint and a completion.
	pathsSDKEvery = 3
	pathsDuration = 30 * time.Second
	// pathsWarmPerSec and pathsWarmDuration are the load before the measured one.
	pathsWarmPerSec   = 200
	pathsWarmDuration = 10 * time.Second
	// recentRuns is how many of the last runs the reads of a run detail go round.
	recentRuns = 256
)

// uncappedEnqueues lifts the enqueue rate limit of a project, 500 runs a second by default, so a
// load on one project meets the limits of the server and not its own.
var uncappedEnqueues = map[string]string{
	"BACKPRESSURE_DEFAULT_MAX_TOKENS":     "1000000",
	"BACKPRESSURE_DEFAULT_REFILL_PER_SEC": "1000000",
}

// pathCalls counts the calls of one path.
type pathCalls struct {
	mu      sync.Mutex
	took    []time.Duration
	refused int
	failed  int
}

func (p *pathCalls) add(status int, took time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case status == http.StatusTooManyRequests:
		p.refused++
	case status < http.StatusOK || status >= http.StatusMultipleChoices:
		p.failed++
	default:
		p.took = append(p.took, took)
	}
}

func (p *pathCalls) fill(res *result, name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	res.latency(name, p.took)
	res.value(name+"_refused", float64(p.refused))
	res.value(name+"_failed", float64(p.failed))
}

// runCallbacks is what the code of a run does while the endpoint holds its call.
type runCallbacks struct {
	client                          *client
	heartbeat, checkpoint, complete pathCalls
}

// run makes the calls of one run, in order.
func (c *runCallbacks) run(ctx context.Context, runID, token string) {
	for _, call := range []struct {
		action string
		body   string
		calls  *pathCalls
	}{
		{action: "heartbeat", body: `{}`, calls: &c.heartbeat},
		{action: "checkpoint", body: `{"state":{"step":1}}`, calls: &c.checkpoint},
		{action: "complete", body: `{"result":{"ok":true}}`, calls: &c.complete},
	} {
		began := time.Now()
		status := c.post(ctx, "/v2/sdk/runs/"+publicid.Encode(domain.IDPrefixRun, runID)+"/"+call.action, token, call.body)
		call.calls.add(status, time.Since(began))
	}
}

// post returns the status of the answer, zero when there was none.
func (c *runCallbacks) post(ctx context.Context, path, token, body string) int {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.client.nextAPI()+path, strings.NewReader(body))
	if err != nil {
		return 0
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.client.http.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	// The body is read so the connection serves the next call.
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// recentIDs is a ring of the last run ids.
type recentIDs struct {
	mu   sync.Mutex
	ids  [recentRuns]string
	next int
}

func (r *recentIDs) add(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ids[r.next%recentRuns] = id
	r.next++
}

// at returns an id of the ring, empty while there is none.
func (r *recentIDs) at(i int) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.next == 0 {
		return ""
	}
	return r.ids[i%min(r.next, recentRuns)]
}

// runPaths offers triggers at the rate of the scenario with reads and run callbacks beside them.
func runPaths(ctx context.Context, e *env, res *result) error {
	project, err := e.newProject(ctx)
	if err != nil {
		return err
	}
	fast, err := e.client.createJob(ctx, jobSpec{Project: project, Name: "bench-paths-fast", EndpointURL: e.endpoint.url(0, "fast")})
	if err != nil {
		return err
	}
	calling, err := e.client.createJob(ctx, jobSpec{Project: project, Name: "bench-paths-calls", EndpointURL: e.endpoint.url(0, callbackTag)})
	if err != nil {
		return err
	}
	targets := make([]target, pathsSDKEvery)
	for i := range targets {
		targets[i] = target{Project: project, JobID: fast}
	}
	targets[0].JobID = calling

	recent := &recentIDs{}
	if err := e.warmPaths(ctx, project, targets, recent); err != nil {
		return err
	}
	callbacks := &runCallbacks{client: e.client}
	e.endpoint.callbacks.Store(callbacks)

	perSecond, duration := e.scale.rate(e.offered(300)), e.scale.dur(pathsDuration)
	res.value("offered_per_sec", float64(perSecond))
	res.value("reads_offered_per_sec", pathsReadsPerSec)
	if err := e.begin(ctx); err != nil {
		return err
	}
	var detail, list pathCalls
	told := recent.add
	e.endpoint.onArrival.Store(&told)
	var out attackOut
	err = together(ctx, "attack",
		func() { e.attackReads(project, recent, duration, &detail, &list) },
		func() { out = e.attack(targets, perSecond, duration, "paths") },
	)
	if err != nil {
		return err
	}

	out.fill(res)
	res.Latencies = map[string]latency{"trigger_api": out.API}
	if err := e.finishLoad(ctx, res, out.Samples, out.Started, out.Ended); err != nil {
		return err
	}
	detail.fill(res, "read_run")
	list.fill(res, "read_list")
	callbacks.heartbeat.fill(res, "sdk_heartbeat")
	callbacks.checkpoint.fill(res, "sdk_checkpoint")
	callbacks.complete.fill(res, "sdk_complete")
	return nil
}

// warmPaths runs the same load for a moment and then analyzes the tables, before anything is
// measured. On an empty table Postgres plans to read all of it, and a connection that prepared
// its statements then goes on doing so while the table grows, until autovacuum analyzes it. When
// that happens is chance, and it doubled the CPU a run costs in some rounds and not in others.
func (e *env) warmPaths(ctx context.Context, project string, targets []target, recent *recentIDs) error {
	e.endpoint.callbacks.Store(&runCallbacks{client: e.client})
	told := recent.add
	e.endpoint.onArrival.Store(&told)
	out := e.attack(targets, pathsWarmPerSec, pathsWarmDuration, "warm")
	if len(out.Samples) == 0 {
		return errors.New("warm up: no trigger was accepted")
	}
	var reads pathCalls
	e.attackReads(project, recent, time.Second, &reads, &reads)

	warmed, err := e.waitFinished(ctx, len(out.Samples), drainBudget(len(out.Samples)))
	if err != nil {
		return err
	}
	if warmed.Finished != warmed.Total {
		return fmt.Errorf("warm up: %d of %d runs finished", warmed.Finished, warmed.Total)
	}
	if _, err := e.runsConn.Exec(ctx, statementMarker+` VACUUM (ANALYZE)`); err != nil {
		return fmt.Errorf("analyze after the warm up: %w", err)
	}
	e.warmed = warmed.Total
	return nil
}

// attackReads asks for run details and run lists in turn at a constant rate.
func (e *env) attackReads(project string, recent *recentIDs, duration time.Duration, detail, list *pathCalls) {
	header := http.Header{"X-Internal-Secret": []string{internalSecret}, "X-Project-Id": []string{project}}
	listPath := "/v2/runs?project_id=" + project + "&limit=20"
	var seq atomic.Int64
	targeter := func(tgt *vegeta.Target) error {
		n := int(seq.Add(1))
		tgt.Method, tgt.Header, tgt.Body = http.MethodGet, header, nil
		api := e.server.apiURL(n / 2)
		tgt.URL = api + listPath
		if n%2 == 0 {
			tgt.URL = api + runPath(recent.at(n/2))
		}
		return nil
	}
	attacker := vegeta.NewAttacker(vegeta.Workers(40), vegeta.MaxWorkers(2000), vegeta.Timeout(30*time.Second), vegeta.Connections(2000))
	pacer := vegeta.ConstantPacer{Freq: pathsReadsPerSec, Per: time.Second}
	for r := range attacker.Attack(targeter, pacer, duration, "reads") {
		calls := detail
		if strings.HasSuffix(r.URL, listPath) {
			calls = list
		}
		calls.add(int(r.Code), r.Latency)
	}
}

// delayDatabase makes every packet to the Postgres container wait, so a round trip to the
// database takes delay longer, as on a network. It needs Linux, tc and a password-less sudo.
func delayDatabase(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	link, err := docker(ctx, "exec", postgresName, "cat", "/sys/class/net/eth0/iflink")
	if err != nil {
		return fmt.Errorf("find the link of the database: %w", err)
	}
	index, err := strconv.Atoi(strings.TrimSpace(link))
	if err != nil {
		return fmt.Errorf("find the link of the database: %w", err)
	}
	file, err := serverMachine.output(ctx, "sh", "-c", fmt.Sprintf("grep -lx %d /sys/class/net/*/ifindex", index))
	if err != nil {
		return fmt.Errorf("no link with index %d leads to the database: %w", index, err)
	}
	name := filepath.Base(filepath.Dir(strings.TrimSpace(file)))
	if _, err := serverMachine.output(ctx, "sudo", "-n", "tc", "qdisc", "replace", "dev", name, "root", "netem", "delay", delay.String(), "limit", "100000"); err != nil {
		return fmt.Errorf("delay the database: %w", err)
	}
	return nil
}
