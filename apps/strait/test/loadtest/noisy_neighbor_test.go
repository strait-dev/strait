//go:build loadtest && integration

package loadtest

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

const (
	// The LOAD-027 bar: beside the noisy project, the p99 trigger to start of the others stays
	// under noisyMaxStartP99, and under noisyMaxRatio times what it is without a noisy project. That
	// is the higher of two figures: alone, and beside the same total load spread evenly. On a server
	// with room to spare the two are the same; on one near its ceiling every start is slower, whoever
	// sends the load, and only the second says what the noisy project itself takes. Runs of a slow
	// endpoint hold every slot of the executor, and the claim has no part in how long: there the
	// others may also wait for one call to end.
	noisyMaxRatio    = 2.0
	noisyMaxStartP99 = time.Second
	// noisyFactor is how many times the load of one quiet project the noisy one offers.
	noisyFactor = 100
	// noisyLead is how long the noisy project runs before the others are measured, so it has
	// its backlog by then.
	noisyLead = 3 * time.Second
)

// noisyCase is one way for a project to be a bad neighbor.
type noisyCase struct {
	Name string
	// Rate is the triggers per second of each quiet project.
	Rate int
	// EndpointDelay is how long the noisy project's endpoint takes to answer.
	EndpointDelay time.Duration
	Env           map[string]string
}

// noisyCases are the loads of LOAD-027. A project is refused above 500 runs a second by default,
// which hides a claim that is not fair, so the cases also raise that limit, and one gives the
// noisy project an endpoint slow enough that its runs wait for the executor's slots.
func noisyCases(tier p0Tier) []noisyCase {
	raised := map[string]string{
		"BACKPRESSURE_DEFAULT_MAX_TOKENS":     "1000000",
		"BACKPRESSURE_DEFAULT_REFILL_PER_SEC": "1000000",
	}
	return []noisyCase{
		{Name: "default-limit", Rate: tier.NoisyRate},
		{Name: "raised-limit", Rate: tier.NoisyRaisedRate, Env: raised},
		{Name: "slow-endpoint", Rate: tier.NoisyRate, EndpointDelay: tier.NoisyDelay, Env: raised},
	}
}

// TestP0NoisyNeighbor offers the load of tier.NoisyProjects small projects alone, and again beside
// one project that triggers 100 times as much as each of them.
func TestP0NoisyNeighbor(t *testing.T) {
	tier := p0TierFromEnv()
	for _, tc := range noisyCases(tier) {
		t.Run("LOAD-027 one project at 100 times the load leaves the others their start p99 "+tc.Name, func(t *testing.T) {
			runNoisyNeighbor(t, tier, tc)
		})
	}
}

func runNoisyNeighbor(t *testing.T, tier p0Tier, tc noisyCase) {
	t.Helper()
	// Every job is created from one address, which the limit of that route would stop.
	stack := startP0Stack(t, tc.Env, map[string]string{"ROUTE_RATE_LIMIT_MULTIPLIER": "100"})
	quiet := make([]vegeta.Target, tier.NoisyProjects)
	for i := range quiet {
		project := stack.inNewProject(t)
		quiet[i] = project.triggerTarget("/v1/jobs/" + project.createHTTPJob(t, fmt.Sprintf("quiet-%d", i)) + "/trigger")
	}
	noisyProject := stack.inNewProject(t)
	noisyJob := noisyProject.createJobAt(t, "noisy", "http", stack.Endpoint.delayedURL(tc.EndpointDelay))
	noisy := noisyProject.triggerTarget("/v1/jobs/" + noisyJob + "/trigger")
	quietLoad := p0Load{Name: "quiet", Rate: tc.Rate * tier.NoisyProjects, Duration: tier.NoisyDuration}

	// The first runs of a server meet cold pools and caches, which would raise the solo figure.
	warm := attackTargets(quiet, p0Load{Name: "warm", Rate: quietLoad.Rate, Duration: 5 * time.Second})
	_, notStarted := stack.startLatencies(warm.Samples, tier.DrainTimeout)
	require.Zero(t, notStarted)

	// The control: the same total load with no neighbor larger than another. What it costs the quiet
	// projects is what a server this busy costs everyone, and not what one project takes from them.
	many := make([]vegeta.Target, noisyFactor)
	for i := range many {
		project := stack.inNewProject(t)
		many[i] = project.triggerTarget("/v1/jobs/" + project.createJobAt(t, fmt.Sprintf("many-%d", i), "http", stack.Endpoint.delayedURL(tc.EndpointDelay)) + "/trigger")
	}

	t.Logf("LOAD-027 %s %s: %d projects at %d/s each, noisy at %d/s", tier.Name, tc.Name, tier.NoisyProjects, tc.Rate, tc.Rate*noisyFactor)
	soloP99 := make([]time.Duration, 0, tier.NoisyRounds)
	evenP99 := make([]time.Duration, 0, tier.NoisyRounds)
	besideP99 := make([]time.Duration, 0, tier.NoisyRounds)
	noisyP99 := make([]time.Duration, 0, tier.NoisyRounds)
	claimP99 := make([]time.Duration, 0, tier.NoisyRounds)
	for round := range tier.NoisyRounds {
		solo := stack.measureQuiet(t, quiet, quietLoad, tier)
		even := stack.measureBeside(t, quiet, quietLoad, many, tc.Rate*noisyFactor, tier)
		beside := stack.measureBeside(t, quiet, quietLoad, []vegeta.Target{noisy}, tc.Rate*noisyFactor, tier)
		t.Logf("LOAD-027 round %d solo:   %s codes=%v", round+1, solo, solo.Result.Codes)
		t.Logf("LOAD-027 round %d even:   %s; the %d projects that share the load: start %s", round+1, even.Quiet, noisyFactor, even.OthersStart)
		t.Logf("LOAD-027 round %d beside: %s codes=%v; the noisy project: start %s codes=%v backlog at the end=%d",
			round+1, beside.Quiet, beside.Quiet.Result.Codes, beside.OthersStart, beside.Others.Codes, beside.Backlog)
		for _, f := range []*quietFigures{&solo, &even.Quiet, &beside.Quiet} {
			require.NotEmpty(t, f.Result.Samples)
			assert.Zero(t, f.NotStarted, "quiet runs that never started")
		}
		soloP99 = append(soloP99, solo.Start.P99)
		evenP99 = append(evenP99, even.Quiet.Start.P99)
		besideP99 = append(besideP99, beside.Quiet.Start.P99)
		noisyP99 = append(noisyP99, beside.OthersStart.P99)
		claimP99 = append(claimP99, beside.Quiet.ClaimWait.P99)
	}

	solo, even, beside := middle(soloP99), middle(evenP99), middle(besideP99)
	overSolo := float64(beside) / float64(max(solo, 1))
	overEven := float64(beside) / float64(max(even, 1))
	t.Logf("LOAD-027 %s median start p99: solo=%s even=%s beside=%s noisy=%s; beside over solo=%.2f, over even=%.2f",
		tc.Name, solo, even, beside, middle(noisyP99), overSolo, overEven)
	recordP0Result(t, "load-027-noisy-neighbor-"+tc.Name, map[string]any{
		"quiet_projects":           tier.NoisyProjects,
		"quiet_rate_per_project":   tc.Rate,
		"noisy_rate":               tc.Rate * noisyFactor,
		"noisy_endpoint_delay_ms":  ms(tc.EndpointDelay),
		"rounds":                   tier.NoisyRounds,
		"solo_start_p99_ms":        ms(solo),
		"even_start_p99_ms":        ms(even),
		"beside_start_p99_ms":      ms(beside),
		"beside_claim_wait_p99_ms": ms(middle(claimP99)),
		"noisy_start_p99_ms":       ms(middle(noisyP99)),
		"beside_to_solo_p99_ratio": overSolo,
		"beside_to_even_p99_ratio": overEven,
	})

	assert.Less(t, beside, noisyMaxStartP99)
	allowed := time.Duration(noisyMaxRatio*float64(max(solo, even))) + tc.EndpointDelay
	assert.Less(t, beside, allowed, "start p99 beside the noisy project against the p99 without it")
}

// middle is the median of the rounds, the higher of the two middle ones for an even count.
func middle(rounds []time.Duration) time.Duration {
	sorted := slices.Sorted(slices.Values(rounds))
	return sorted[len(sorted)/2]
}

// quietFigures is one measurement of the quiet projects.
type quietFigures struct {
	Result     attackResult
	Start      latencySummary
	NotStarted int
	// ClaimWait is the part of the start the runs waited in the queue, from the database's stamps.
	ClaimWait latencySummary
}

func (f quietFigures) String() string {
	return fmt.Sprintf("start %s; queued to claimed %s; not_started=%d api_p99=%s",
		f.Start, f.ClaimWait, f.NotStarted, f.Result.APILatency.P99.Round(time.Millisecond))
}

// besideFigures is what the quiet projects get beside another load.
type besideFigures struct {
	Quiet       quietFigures
	Others      attackResult
	OthersStart latencySummary
	// Backlog is how many runs of the other load had not started when it stopped.
	Backlog int
}

// measureBeside measures the quiet projects while others trigger rate runs a second, and waits for
// the runs of both to start.
func (s *p0Stack) measureBeside(t *testing.T, quiet []vegeta.Target, load p0Load, others []vegeta.Target, rate int, tier p0Tier) besideFigures {
	t.Helper()
	var f besideFigures
	wg := tasks.New(t)
	wg.Go(func() {
		f.Others = attackTargets(others, p0Load{Name: "others", Rate: rate, Duration: noisyLead + load.Duration})
		f.Backlog = s.Endpoint.waiting(f.Others.Samples)
	})
	time.Sleep(noisyLead)
	f.Quiet = s.measureQuiet(t, quiet, load, tier)
	wg.Wait()
	starts, notStarted := s.startLatencies(f.Others.Samples, tier.DrainTimeout)
	assert.Zero(t, notStarted, "runs of the other load that never started")
	f.OthersStart = summarize(starts)
	return f
}

func (s *p0Stack) measureQuiet(t *testing.T, targets []vegeta.Target, load p0Load, tier p0Tier) quietFigures {
	t.Helper()
	f := quietFigures{Result: attackTargets(targets, load)}
	latencies, notStarted := s.startLatencies(f.Result.Samples, tier.DrainTimeout)
	f.Start, f.NotStarted = summarize(latencies), notStarted
	f.ClaimWait = summarize(claimWaits(t, f.Result.Samples))
	return f
}

// claimWaits is how long each run was queued before a claim took it, on the database clock.
func claimWaits(t *testing.T, samples []triggerSample) []time.Duration {
	t.Helper()
	ids := make([]string, len(samples))
	for i := range samples {
		ids[i] = samples[i].RunID
	}
	rows, err := testEnv.DB.Pool.Query(context.Background(), `
		SELECT extract(epoch FROM started_at - queued_at)::float8 FROM runs
		WHERE id = ANY($1::uuid[]) AND started_at IS NOT NULL AND queued_at IS NOT NULL`, ids)
	require.NoError(t, err)
	defer rows.Close()
	waits := make([]time.Duration, 0, len(samples))
	for rows.Next() {
		var seconds float64
		require.NoError(t, rows.Scan(&seconds))
		waits = append(waits, time.Duration(seconds*float64(time.Second)))
	}
	require.NoError(t, rows.Err())
	return waits
}

// inNewProject is the same server and endpoint in a project of its own.
func (s *p0Stack) inNewProject(t *testing.T) *p0Stack {
	t.Helper()
	other := *s
	other.ProjectID = testutil.ID(strings.ToLower(t.Name()) + newID())
	return &other
}

// triggerTarget is a trigger call of the stack's project.
func (s *p0Stack) triggerTarget(path string) vegeta.Target {
	return vegeta.Target{
		Method: http.MethodPost,
		URL:    s.URL + path,
		Body:   []byte(p0TriggerBody),
		Header: http.Header{
			"Content-Type":      []string{"application/json"},
			"X-Internal-Secret": []string{p0InternalSecret},
			"X-Project-Id":      []string{s.ProjectID},
		},
	}
}
