package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func lat(p50, p99 float64) latency {
	return latency{N: 100, P50: p50, P95: p99, P99: p99, Max: p99}
}

func TestStepOutJudge(t *testing.T) {
	t.Parallel()

	rate := area{Kind: kindRate}
	burst := area{Kind: kindBurst, Budget: 20 * time.Second}
	tests := []struct {
		name    string
		area    area
		step    stepOut
		held    bool
		reasons []string
	}{
		{
			name: "a clean rate step holds", area: rate, held: true,
			step: stepOut{Latencies: map[string]latency{"start": lat(20, 400)}},
		},
		{
			name: "start p99 over a second breaks a rate step", area: rate,
			step:    stepOut{Latencies: map[string]latency{"start": lat(200, 1500)}},
			reasons: []string{"start p99 1500 ms"},
		},
		{
			name: "handoff p99 over a second breaks a rate step", area: rate,
			step:    stepOut{Latencies: map[string]latency{"start": lat(20, 100), "handoff": lat(300, 2000)}},
			reasons: []string{"handoff p99 2000 ms"},
		},
		{
			name: "delivery p99 over a second breaks a rate step", area: rate,
			step:    stepOut{Latencies: map[string]latency{"start": lat(20, 100), "delivery": lat(300, 1200)}},
			reasons: []string{"delivery p99 1200 ms"},
		},
		{
			name: "read p99 over a second breaks a rate step", area: rate,
			step:    stepOut{Latencies: map[string]latency{"read": lat(20, 1100)}},
			reasons: []string{"read p99 1100 ms"},
		},
		{
			name: "any error breaks the step", area: rate,
			step:    stepOut{ErrorRate: 0.0005},
			reasons: []string{"errors 0.05%"},
		},
		{
			name: "shed over one percent breaks the step", area: rate,
			step:    stepOut{ShedRate: 0.02},
			reasons: []string{"shed 2.0%"},
		},
		{
			name: "shed at one percent holds", area: rate, held: true,
			step: stepOut{ShedRate: 0.01},
		},
		{
			name: "an accepted unit that never finished breaks the step", area: rate,
			step:    stepOut{Units: 100, Unfinished: 3},
			reasons: []string{"3 of 100 units unfinished"},
		},
		{
			name: "a burst inside its budget holds even with a long start", area: burst, held: true,
			step: stepOut{DrainSecs: 19, Latencies: map[string]latency{"start": lat(8000, 15000)}},
		},
		{
			name: "a burst over its budget breaks", area: burst,
			step:    stepOut{DrainSecs: 21},
			reasons: []string{"took 21 s of a 20 s budget"},
		},
		{
			name: "a burst uses the default budget when the area names none", area: area{Kind: kindBurst},
			step:    stepOut{DrainSecs: 31},
			reasons: []string{"took 31 s of a 30 s budget"},
		},
		{
			name: "a stream event p99 over a second breaks a burst", area: burst,
			step:    stepOut{Latencies: map[string]latency{"stream": lat(100, 1300)}},
			reasons: []string{"stream p99 1300 ms"},
		},
		{
			name: "every missed objective is named", area: rate,
			step:    stepOut{ErrorRate: 0.1, ShedRate: 0.5, Latencies: map[string]latency{"start": lat(1, 5000)}},
			reasons: []string{"errors 10.00%", "shed 50.0%", "start p99 5000 ms"},
		},
	}
	for _, tt := range tests {
		t.Run("LOAD-033 "+tt.name, func(t *testing.T) {
			t.Parallel()

			step := tt.step
			step.judge(tt.area)
			assert.Equal(t, tt.held, step.Held)
			for _, reason := range tt.reasons {
				assert.Contains(t, step.Why, reason)
			}
			if tt.held {
				assert.Empty(t, step.Why)
			}
		})
	}
}

func TestStepOutApplyCodes(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 shed and errors are separate shares of the offers", func(t *testing.T) {
		t.Parallel()

		var s stepOut
		s.applyCodes(map[string]int{"201": 90, "429": 6, "500": 3, "0": 1}, 100)

		assert.InDelta(t, 0.06, s.ShedRate, 1e-9)
		assert.InDelta(t, 0.04, s.ErrorRate, 1e-9)
		assert.Equal(t, 100, s.Offered)
	})
}

func TestCellResultFinish(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 the maximum is the last step that held and the common load is the first", func(t *testing.T) {
		t.Parallel()

		cr := &cellResult{Steps: []stepOut{
			{Load: 100, Held: true, UnitsPerSec: 98},
			{Load: 200, Held: true, UnitsPerSec: 195},
			{Load: 400, Held: false, UnitsPerSec: 300},
		}}

		cr.finish()

		assert.InDelta(t, 200, cr.MaxLoad, 0)
		assert.InDelta(t, 195, cr.MaxUnitsPerSec, 0)
		require.NotNil(t, cr.Common)
		assert.InDelta(t, 100, cr.Common.Load, 0)
	})

	t.Run("LOAD-033 a cell whose first step broke has no maximum", func(t *testing.T) {
		t.Parallel()

		cr := &cellResult{Steps: []stepOut{{Load: 100, Held: false}}}

		cr.finish()

		assert.Zero(t, cr.MaxLoad)
		require.NotNil(t, cr.Common)
	})
}

func cellOf(area, binary string, peak, startP99 float64) *cellResult {
	cr := &cellResult{Area: area, Title: area, Binary: binary, Config: "default", MaxLoad: peak}
	cr.Common = &stepOut{Load: 10, Held: true, Latencies: map[string]latency{"start": lat(startP99/2, startP99)}}
	cr.Steps = []stepOut{*cr.Common}
	return cr
}

func TestCompare(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		c       *cellResult
		other   *cellResult
		verdict string
	}{
		{name: "more load is better", c: cellOf("a", "v2-head", 300, 50), other: cellOf("a", "master", 200, 50), verdict: "better"},
		{name: "less load is worse", c: cellOf("a", "v2-head", 150, 50), other: cellOf("a", "master", 200, 50), verdict: "worse"},
		{name: "within ten percent is the same", c: cellOf("a", "v2-head", 210, 50), other: cellOf("a", "master", 200, 50), verdict: "same"},
		{name: "the same load with a lower p99 is better", c: cellOf("a", "v2-head", 200, 100), other: cellOf("a", "master", 200, 400), verdict: "better"},
		{name: "the same load with a higher p99 is worse", c: cellOf("a", "v2-head", 200, 400), other: cellOf("a", "master", 200, 100), verdict: "worse"},
		{name: "a p99 gap under five milliseconds is the same", c: cellOf("a", "v2-head", 200, 1), other: cellOf("a", "master", 200, 4), verdict: "same"},
		{name: "a baseline that held nothing is beaten by anything", c: cellOf("a", "v2-head", 50, 50), other: cellOf("a", "master", 0, 50), verdict: "better"},
		{name: "two cells that held nothing are the same", c: cellOf("a", "v2-head", 0, 50), other: cellOf("a", "master", 0, 50), verdict: "same"},
		{name: "a missing cell cannot be compared", c: cellOf("a", "v2-head", 100, 50), other: nil, verdict: "n/a"},
		{name: "an invalid cell cannot be compared", c: cellOf("a", "v2-head", 100, 50), other: func() *cellResult {
			cr := cellOf("a", "master", 100, 50)
			cr.Invalid = "2 endpoint circuits were open after step 300"
			return cr
		}(), verdict: "n/a"},
		{name: "a skipped cell cannot be compared", c: func() *cellResult {
			cr := cellOf("a", "v2-head", 100, 50)
			cr.Skipped = "not supported"
			return cr
		}(), other: cellOf("a", "master", 100, 50), verdict: "n/a"},
		{name: "a failed cell with no steps cannot be compared", c: cellOf("a", "v2-head", 100, 50), other: &cellResult{Failed: "setup: boom"}, verdict: "n/a"},
	}
	for _, tt := range tests {
		t.Run("LOAD-033 "+tt.name, func(t *testing.T) {
			t.Parallel()

			got := compare(tt.c, tt.other)

			assert.Equal(t, tt.verdict, got.Verdict, got.Why)
		})
	}

	t.Run("LOAD-033 holding a step against a column that held none says so without a ratio", func(t *testing.T) {
		t.Parallel()

		got := compare(cellOf("a", "v2-head", 50, 50), cellOf("a", "master", 0, 50))

		assert.Equal(t, "better", got.Verdict)
		assert.Zero(t, got.MaxLoadRatio)
		assert.Contains(t, got.Why, "held no step")
	})

	t.Run("LOAD-033 holding no step against a column that held one is worse", func(t *testing.T) {
		t.Parallel()

		got := compare(cellOf("a", "v2-head", 0, 50), cellOf("a", "master", 50, 50))

		assert.Equal(t, "worse", got.Verdict)
		assert.Contains(t, got.Why, "holds no step")
	})

	t.Run("LOAD-033 the tie break reads the latency the area is about", func(t *testing.T) {
		t.Parallel()

		mk := func(binary string, p99 float64) *cellResult {
			cr := cellOf("10-api-reads", binary, 800, 5)
			cr.Common.Latencies["read"] = lat(p99/2, p99)
			return cr
		}

		got := compare(mk("v2-head", 20), mk("master", 200))

		assert.Equal(t, "better", got.Verdict)
		assert.Contains(t, got.Why, "read p99")
	})
}

func TestPrimaryLatency(t *testing.T) {
	t.Parallel()

	for area, want := range map[string]string{
		"01-http-runs": "start", "07-event-waits": "resume", "10-api-reads": "read",
		"11-sse-10000": "stream", "09-webhooks": "start", "08-job-chaining": "start",
	} {
		t.Run("LOAD-033 "+area, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, want, primaryLatency(area))
		})
	}
}

func TestPipelineTimings(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	steps := diamondShape("job")
	run := pipelineRun{Name: "w1", SentAt: t0}

	t.Run("LOAD-033 roots wait to start and the rest wait behind their dependencies", func(t *testing.T) {
		t.Parallel()

		calls := map[stepKey]call{
			{Run: "w1", Step: "a"}: {Arrived: at(10), Answered: at(20)},
			{Run: "w1", Step: "b"}: {Arrived: at(30), Answered: at(60)},
			{Run: "w1", Step: "c"}: {Arrived: at(25), Answered: at(40)},
			{Run: "w1", Step: "d"}: {Arrived: at(90), Answered: at(100)},
		}

		start, handoff, total, missing := pipelineTimings(calls, []pipelineRun{run}, steps)

		assert.Equal(t, []time.Duration{10 * time.Millisecond}, start)
		assert.ElementsMatch(t, []time.Duration{10 * time.Millisecond, 5 * time.Millisecond, 30 * time.Millisecond}, handoff)
		assert.Equal(t, []time.Duration{100 * time.Millisecond}, total)
		assert.Zero(t, missing)
	})

	t.Run("LOAD-033 a run with a step that never called has no total", func(t *testing.T) {
		t.Parallel()

		calls := map[stepKey]call{
			{Run: "w1", Step: "a"}: {Arrived: at(10), Answered: at(20)},
			{Run: "w1", Step: "b"}: {Arrived: at(30), Answered: at(60)},
		}

		start, _, total, missing := pipelineTimings(calls, []pipelineRun{run}, steps)

		assert.Len(t, start, 1)
		assert.Empty(t, total)
		assert.Equal(t, 2, missing)
	})
}

func TestPipelineShapes(t *testing.T) {
	t.Parallel()

	refs := func(steps []pipelineStep) []string {
		out := make([]string, len(steps))
		for i, s := range steps {
			out[i] = s.Ref
		}
		return out
	}
	known := func(t *testing.T, steps []pipelineStep) {
		t.Helper()
		seen := map[string]bool{}
		for _, s := range steps {
			for _, d := range s.DependsOn {
				assert.True(t, seen[d], "%s depends on %s, which is not defined before it", s.Ref, d)
			}
			seen[s.Ref] = true
		}
		assert.Len(t, seen, len(steps), "refs are unique")
	}

	t.Run("LOAD-033 a chain of 50 depends step on step", func(t *testing.T) {
		t.Parallel()

		steps := chainShape(50)("job")

		require.Len(t, steps, 50)
		known(t, steps)
		assert.Empty(t, steps[0].DependsOn)
		assert.Equal(t, []string{steps[48].Ref}, steps[49].DependsOn)
	})

	t.Run("LOAD-033 a fan-out of 998 children has a root and a join", func(t *testing.T) {
		t.Parallel()

		steps := fanShape(998)("job")

		require.Len(t, steps, 1000)
		known(t, steps)
		assert.Len(t, steps[len(steps)-1].DependsOn, 998)
	})

	t.Run("LOAD-033 the diamond and the 5 level DAG have fan-in at the join", func(t *testing.T) {
		t.Parallel()

		diamond := diamondShape("job")
		five := fiveLevelShape("job")

		known(t, diamond)
		known(t, five)
		assert.Equal(t, []string{"a", "b", "c", "d"}, refs(diamond))
		assert.ElementsMatch(t, []string{"b", "c"}, diamond[3].DependsOn)
		assert.Len(t, five, 11)
		assert.Equal(t, []string{"d1", "d2"}, five[len(five)-1].DependsOn)
	})
}

func TestPace(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 pace calls the function at the rate for the hold", func(t *testing.T) {
		t.Parallel()

		var calls atomic.Int64

		n, first, last, err := pace(t.Context(), 100, 300*time.Millisecond, func(int) { calls.Add(1) })

		require.NoError(t, err)
		assert.Equal(t, int(calls.Load()), n)
		assert.InDelta(t, 30, n, 3)
		assert.False(t, last.Before(first))
		assert.Less(t, last.Sub(first), 400*time.Millisecond)
	})

	t.Run("LOAD-033 a load under one a second spaces the calls out", func(t *testing.T) {
		t.Parallel()

		n, _, _, err := pace(t.Context(), 4, 900*time.Millisecond, func(int) {})

		require.NoError(t, err)
		assert.Equal(t, 4, n)
	})

	t.Run("LOAD-033 a cancelled context stops the offers", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		n, _, _, err := pace(ctx, 1000, time.Second, func(int) {})

		require.NoError(t, err)
		assert.Zero(t, n)
	})

	t.Run("LOAD-033 a call that panics ends the load with its error", func(t *testing.T) {
		t.Parallel()

		n, _, _, err := pace(t.Context(), 1000, time.Minute, func(i int) {
			if i == 3 {
				panic("broken offer")
			}
		})

		_, panicked := errors.AsType[*tick.PanicError](err)
		assert.True(t, panicked, "the error is %v", err)
		assert.Less(t, n, 1000)
	})

	t.Run("LOAD-033 every call of a burst starts after the context ended", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var calls atomic.Int64

		require.NoError(t, each(ctx, 4, "offer", 100, func(int) { calls.Add(1) }))

		assert.EqualValues(t, 100, calls.Load())
	})
}

func TestAreas(t *testing.T) {
	t.Parallel()

	areas := allAreas()

	t.Run("LOAD-033 every area of the brief has a row", func(t *testing.T) {
		t.Parallel()

		names := make([]string, 0, len(areas))
		for _, a := range areas {
			names = append(names, a.Name)
		}
		for _, prefix := range []string{"01-", "02-", "03-", "04-", "05-", "06-", "07-", "08-", "09-", "10-", "11-", "12-", "13-"} {
			assert.True(t, slices.ContainsFunc(names, func(n string) bool { return strings.HasPrefix(n, prefix) }), "no area %s", prefix)
		}
	})

	t.Run("LOAD-033 names are unique and the steps ascend", func(t *testing.T) {
		t.Parallel()

		seen := map[string]bool{}
		for _, a := range areas {
			assert.False(t, seen[a.Name], "duplicate area %s", a.Name)
			seen[a.Name] = true
			assert.True(t, slices.IsSorted(a.Steps), "%s steps must ascend", a.Name)
			if a.Needs == nil {
				assert.NotNil(t, a.Setup, "%s has no setup", a.Name)
				assert.NotEmpty(t, a.Steps, "%s has no steps", a.Name)
			}
		}
	})

	t.Run("LOAD-033 the ladders reach past the loads the last matrix held", func(t *testing.T) {
		t.Parallel()

		held := map[string]float64{
			"03-chain-50": 8, "04-fanout-1000": 4, "06-schedules": 10000, "11-sse-1000": 1000, "11-sse-10000": 10000,
		}
		for _, a := range areas {
			if top, ok := held[a.Name]; ok {
				assert.Greater(t, slices.Max(a.Steps), top, a.Name)
				assert.Contains(t, a.Steps, top, "%s keeps the load the older cells were read at", a.Name)
			}
			if a.Always != 0 {
				assert.Contains(t, a.Steps, a.Always, a.Name)
			}
		}
	})

	t.Run("LOAD-033 a step that broke ends the ladder but for the load the report carries", func(t *testing.T) {
		t.Parallel()

		a := area{Steps: []float64{1, 2, 3, 4}, Always: 3}
		broke := []stepOut{{Load: 1, Held: false}}

		assert.True(t, a.runsNext(nil, 1), "the first step always runs")
		assert.False(t, a.runsNext(broke, 2))
		assert.True(t, a.runsNext(broke, 3))
		assert.False(t, a.runsNext([]stepOut{{Load: 1, Held: false}, {Load: 3, Held: false}}, 4))
		assert.True(t, a.runsNext([]stepOut{{Load: 1, Held: true}}, 2))
	})

	t.Run("LOAD-033 longer steps get a longer cell", func(t *testing.T) {
		t.Parallel()

		a := area{Timeout: 25 * time.Minute}

		assert.Equal(t, cellTimeout, (&area{}).timeout(scale{Duration: 0.1}), "a quick pass keeps the bound")
		assert.Equal(t, 50*time.Minute, a.timeout(scale{Duration: 2}))
	})

	t.Run("LOAD-033 an unknown area is refused", func(t *testing.T) {
		t.Parallel()

		_, err := selectAreas("01-http-runs,99-nope")

		require.Error(t, err)
		assert.Contains(t, err.Error(), "99-nope")
	})

	t.Run("LOAD-033 areas are picked in the order named", func(t *testing.T) {
		t.Parallel()

		got, err := selectAreas("12-tenants, 01-http-runs")

		require.NoError(t, err)
		require.Len(t, got, 2)
		assert.Equal(t, "12-tenants", got[0].Name)
	})

	t.Run("LOAD-033 log drains are skipped with a reason", func(t *testing.T) {
		t.Parallel()

		got, err := selectAreas("09-log-drains")

		require.NoError(t, err)
		assert.NotEmpty(t, got[0].Needs("master"))
	})
}

func TestParseLoads(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 loads are read in the order given", func(t *testing.T) {
		t.Parallel()

		got, err := parseLoads("300, 450.5")

		require.NoError(t, err)
		assert.Equal(t, []float64{300, 450.5}, got)
	})

	t.Run("LOAD-033 no loads leave the ladders as they are", func(t *testing.T) {
		t.Parallel()

		got, err := parseLoads("")

		require.NoError(t, err)
		assert.Empty(t, got)
	})

	for _, list := range []string{"fast", "0", "-5", "300,"} {
		t.Run("LOAD-033 refuses "+list, func(t *testing.T) {
			t.Parallel()

			_, err := parseLoads(list)

			assert.Error(t, err)
		})
	}
}

func TestCapacityReportHealth(t *testing.T) {
	t.Parallel()

	health := seriesOf("runs.dead_ratio", 0.01, 0.01, 0.04)
	health.Verdict, health.Failures = healthFail, []string{"runs.dead_ratio rose from 0.01 to 0.04"}
	step := stepOut{Load: 50, Held: true, Health: health}
	cell := &cellResult{
		Area: "01-http-runs", Title: "HTTP job runs", Unit: "triggers/s", Kind: string(kindRate), Binary: "v2-final", Config: "default", Round: 1,
		Steps: []stepOut{step}, Common: &step, MaxLoad: 50,
	}

	rep := buildCapacity([]*cellResult{cell}, nil, 8)
	var md strings.Builder
	require.NoError(t, renderCapacityMarkdown(rep, &md))

	assert.Contains(t, md.String(), "## Queue health", "LOAD-040 the report has the numbers of the highest load held")
	assert.Contains(t, md.String(), "| HTTP job runs | 50 | 0.01 to 0.04 |")
	assert.Contains(t, md.String(), "fail: runs.dead_ratio rose from 0.01 to 0.04")
	trimmed := rep.Areas[0].Configs["default"].Cells["D"].Steps[0].Health
	assert.Empty(t, trimmed.Samples, "LOAD-040 capacity.json leaves the readings out")
	assert.InDelta(t, 0.04, trimmed.Metrics["runs.dead_ratio"].Last, 1e-9)
	assert.Len(t, cell.Steps[0].Health.Samples, 3, "LOAD-040 the recorded cell keeps them")
}

func TestSink(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 the sink keeps the first delivery of each run", func(t *testing.T) {
		t.Parallel()

		receiver, err := startSink()
		require.NoError(t, err)
		t.Cleanup(func() { receiver.close(context.Background()) })
		post := func(body string) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, receiver.URL, strings.NewReader(body))
			require.NoError(t, err)
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
		}

		post(`{"type":"run.completed","data":{"run_id":"r1"}}`)
		first, ok := receiver.arrival("r1")
		require.True(t, ok)
		post(`{"type":"run.completed","data":{"run_id": "r1"}}`)
		post(`{"run_id":"r2"}`)
		post(`no id here`)

		again, _ := receiver.arrival("r1")
		assert.Equal(t, first, again)
		assert.Equal(t, 2, receiver.count([]string{"r1", "r2", "r3"}))
		_, ok = receiver.arrival("r3")
		assert.False(t, ok)
	})
}

func TestRouteName(t *testing.T) {
	t.Parallel()

	for url, want := range map[string]string{
		"http://x/v1/runs?limit=50":              "runs_list",
		"http://x/v1/runs/0198-abc":              "run_detail",
		"http://x/v1/stats":                      "stats",
		"http://x/v1/analytics/performance":      "dashboard",
		"http://x/v1/analytics/performance?a=b":  "dashboard",
		"http://x/v1/runs/0198-abc/not-a-stream": "run_detail",
	} {
		t.Run("LOAD-033 "+url, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, want, routeName(url))
		})
	}
}

func TestReadStream(t *testing.T) {
	t.Parallel()

	serve := func(t *testing.T, handler http.HandlerFunc) (string, *http.Client) {
		t.Helper()
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		return srv.URL, srv.Client()
	}
	sem := make(chan struct{}, 4)

	t.Run("LOAD-033 a stream ends at the event that says the run completed", func(t *testing.T) {
		t.Parallel()

		url, client := serve(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: status\ndata: {\"status\":\"running\"}\n\n")
			w.(http.Flusher).Flush()
			_, _ = fmt.Fprint(w, "event: status\ndata: {\"status\":\"completed\"}\n\n")
		})

		got := readStream(t.Context(), client, url, "p", sem)

		assert.Equal(t, http.StatusOK, got.status)
		assert.False(t, got.opened.IsZero())
		assert.False(t, got.terminal.IsZero())
		assert.False(t, got.terminal.Before(got.opened))
	})

	t.Run("LOAD-033 a stream the server closes early has no terminal event", func(t *testing.T) {
		t.Parallel()

		url, client := serve(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprint(w, "data: {\"status\":\"running\"}\n\n")
		})

		got := readStream(t.Context(), client, url, "p", sem)

		assert.Equal(t, http.StatusOK, got.status)
		assert.True(t, got.terminal.IsZero())
	})

	t.Run("LOAD-033 a refused open keeps the status and the start of the body", func(t *testing.T) {
		t.Parallel()

		url, client := serve(t, func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "database admission control throttled", http.StatusTooManyRequests)
		})

		got := readStream(t.Context(), client, url, "p", sem)

		assert.Equal(t, http.StatusTooManyRequests, got.status)
		assert.Contains(t, got.refusal, "admission control")
		assert.True(t, got.terminal.IsZero())
	})
}

func capacityCells() []*cellResult {
	mk := func(area, binary, config string, round int, maxLoad, p99 float64, note string) *cellResult {
		cr := cellOf(area, binary, maxLoad, p99)
		cr.Config = config
		cr.Round = round
		cr.Unit = "triggers/s"
		cr.Kind = "rate"
		cr.VCPU = 4
		cr.StatementTrack = "top"
		cr.MaxUnitsPerSec = maxLoad * 0.97
		cr.Common.Cost = cost{Units: 100, Statements: 40, Commits: 6, WALBytes: 9000, PostgresCPUMs: 3.5}
		cr.Common.Values = map[string]float64{"never_started": 0}
		cr.Common.Latencies["stage_queued_to_claimed"] = lat(p99/4, p99/2)
		cr.Steps = []stepOut{*cr.Common, {Load: maxLoad * 2, Held: false, Why: note}}
		return cr
	}
	return []*cellResult{
		mk("01-http-runs", "master", "default", 1, 200, 80, "start p99 5384 ms"),
		mk("01-http-runs", "v2-before", "default", 1, 300, 60, "shed 12.0%"),
		mk("01-http-runs", "v2-evening", "default", 1, 400, 50, "shed 5.0%"),
		mk("01-http-runs", "v2-final", "default", 3, 520, 38, "start p99 1800 ms"),
		mk("01-http-runs", "v2-final", "default", 1, 480, 42, "start p99 1800 ms"),
		mk("01-http-runs", "v2-final", "default", 2, 500, 40, "start p99 1800 ms"),
		mk("01-http-runs", "v2-final", "pool200", 1, 800, 30, "shed 3.0%"),
		{Area: "09-log-drains", Title: "Log drain deliveries", Binary: "master", Config: "default", Round: 1, Skipped: "no receiver"},
		{Area: "09-log-drains", Title: "Log drain deliveries", Binary: "v2-final", Config: "default", Round: 1, Skipped: "no receiver"},
	}
}

func TestRoundsFor(t *testing.T) {
	t.Parallel()

	single := map[string]bool{"11-sse-1000": true}

	t.Run("LOAD-033 a headline area takes every round and a single round area takes one", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, 3, roundsFor("01-http-runs", 3, single))
		assert.Equal(t, 1, roundsFor("11-sse-1000", 3, single))
	})

	t.Run("LOAD-033 fewer rounds than one still measure once", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, 1, roundsFor("01-http-runs", 0, nil))
	})

	t.Run("LOAD-033 the single round list is parsed from the flag", func(t *testing.T) {
		t.Parallel()

		got := parseSet(" 11-sse-1000, 12-tenants ,")

		assert.Equal(t, map[string]bool{"11-sse-1000": true, "12-tenants": true}, got)
	})
}

func TestCellFile(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a cell file names its round and is read back", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "cells"), 0o755))
		cr := cellOf("01-http-runs", "master", 200, 50)
		cr.Round = 2

		require.NoError(t, writeCell(dir, cr))

		assert.FileExists(t, filepath.Join(dir, "cells", "01-http-runs__master__default__r2.json"))
		assert.True(t, cellDone(dir, cr))
		got, err := loadCells(dir)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, 2, got[0].Round)
	})

	t.Run("LOAD-033 a cell that was not run is not done", func(t *testing.T) {
		t.Parallel()

		cr := cellOf("01-http-runs", "master", 200, 50)
		cr.Round = 3

		assert.False(t, cellDone(t.TempDir(), cr))
	})
}

func TestMedianAndSpread(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 the median of an odd count is the middle value", func(t *testing.T) {
		t.Parallel()

		assert.InDelta(t, 5, median([]float64{9, 1, 5}), 1e-9)
	})

	t.Run("LOAD-033 the median of an even count is the mean of the middle two", func(t *testing.T) {
		t.Parallel()

		assert.InDelta(t, 2.5, median([]float64{4, 1, 2, 3}), 1e-9)
	})

	t.Run("LOAD-033 a spread keeps the median, the extremes and the values in round order", func(t *testing.T) {
		t.Parallel()

		got := spreadOf([]float64{9, 1, 5})

		assert.InDelta(t, 5, got.Median, 1e-9)
		assert.InDelta(t, 1, got.Min, 1e-9)
		assert.InDelta(t, 9, got.Max, 1e-9)
		assert.Equal(t, []float64{9, 1, 5}, got.Values)
	})

	t.Run("LOAD-033 a spread text shows the range only when the rounds differ", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, "5 (1 to 9)", spreadText(spreadOf([]float64{9, 1, 5})))
		assert.Equal(t, "7", spreadText(spreadOf([]float64{7, 7, 7})))
		assert.Equal(t, "7", spreadText(spreadOf([]float64{7})))
	})
}

func TestNoisyColumn(t *testing.T) {
	t.Parallel()

	rounds := func(maxes, p99s []float64) []*cellResult {
		out := make([]*cellResult, len(maxes))
		for i := range maxes {
			out[i] = cellOf("01-http-runs", "master", maxes[i], p99s[i])
			out[i].Round = i + 1
		}
		return out
	}
	tests := []struct {
		name  string
		cells []*cellResult
		noisy bool
		why   string
	}{
		{name: "rounds within 2x are steady", cells: rounds([]float64{200, 300, 250}, []float64{50, 80, 60})},
		{name: "a maximum load more than 2x apart is noisy", cells: rounds([]float64{100, 300, 120}, []float64{50, 50, 50}), noisy: true, why: "max load"},
		{name: "a round that held nothing against one that held a step is noisy", cells: rounds([]float64{0, 100}, []float64{50, 50}), noisy: true, why: "max load"},
		{name: "a p99 more than 2x apart is noisy", cells: rounds([]float64{200, 200, 200}, []float64{20, 90, 30}), noisy: true, why: "start p99"},
		{name: "a p99 gap under ten milliseconds is not noise", cells: rounds([]float64{200, 200}, []float64{2, 9}), noisy: false},
		{name: "one round cannot disagree", cells: rounds([]float64{200}, []float64{50})},
		{name: "exactly 2x is not more than 2x", cells: rounds([]float64{100, 200}, []float64{50, 50})},
	}
	for _, tt := range tests {
		t.Run("LOAD-033 "+tt.name, func(t *testing.T) {
			t.Parallel()

			noisy, why := noisyColumn(tt.cells)

			assert.Equal(t, tt.noisy, noisy, why)
			if tt.noisy {
				assert.Contains(t, why, tt.why)
			}
		})
	}
}

func TestBuildCapacity(t *testing.T) {
	t.Parallel()

	rep := buildCapacity(capacityCells(), map[string]string{"master": "ac094a3c8", "v2-final": "731614ee2"}, 8)

	t.Run("LOAD-033 the cells of an area are placed under A, B, C and D", func(t *testing.T) {
		t.Parallel()

		require.Len(t, rep.Areas, 2)
		httpArea := rep.Areas[0]
		assert.Equal(t, "01-http-runs", httpArea.Area)
		cfg := httpArea.Configs["default"]
		require.NotNil(t, cfg)
		for _, role := range []string{"A", "B", "C", "D"} {
			assert.Contains(t, cfg.Cells, role)
		}
		assert.Contains(t, httpArea.Configs, "pool200")
	})

	t.Run("LOAD-033 the round with the median maximum load stands for the column", func(t *testing.T) {
		t.Parallel()

		cfg := rep.Areas[0].Configs["default"]

		assert.Equal(t, 2, cfg.Cells["D"].Round)
		assert.InDelta(t, 500, cfg.Cells["D"].MaxLoad, 1e-9)
	})

	t.Run("LOAD-033 a column carries the spread of its rounds", func(t *testing.T) {
		t.Parallel()

		col := rep.Areas[0].Configs["default"].Columns["D"]

		require.NotNil(t, col)
		assert.Equal(t, 3, col.Rounds)
		assert.False(t, col.Noisy)
		got := col.Figures["max_load"]
		assert.InDelta(t, 500, got.Median, 1e-9)
		assert.InDelta(t, 480, got.Min, 1e-9)
		assert.InDelta(t, 520, got.Max, 1e-9)
		assert.Equal(t, []float64{480, 500, 520}, got.Values)
		assert.Contains(t, col.Figures, "statements_per_unit")
		assert.Contains(t, col.Figures, "start_p99_ms")
		assert.Contains(t, col.Figures, "stage_queued_to_claimed_p99_ms")
	})

	t.Run("LOAD-033 D is judged against A, B and C", func(t *testing.T) {
		t.Parallel()

		cfg := rep.Areas[0].Configs["default"]

		assert.Equal(t, "better", cfg.VsA.Verdict)
		assert.Equal(t, "better", cfg.VsB.Verdict)
		assert.Equal(t, "better", cfg.VsC.Verdict)
		assert.InDelta(t, 2.5, cfg.VsA.MaxLoadRatio, 1e-9)
		assert.InDelta(t, 500.0/300.0, cfg.VsB.MaxLoadRatio, 1e-9)
		assert.InDelta(t, 500.0/400.0, cfg.VsC.MaxLoadRatio, 1e-9)
	})

	t.Run("LOAD-033 an area with only skipped cells is not compared", func(t *testing.T) {
		t.Parallel()

		cfg := rep.Areas[1].Configs["default"]

		assert.Equal(t, "n/a", cfg.VsA.Verdict)
		assert.Contains(t, cfg.VsA.Why, "no receiver")
	})

	t.Run("LOAD-033 the box, the statement count and the binaries are named", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, 4, rep.Box["vcpu"])
		assert.Equal(t, 8, rep.Box["memory_gb"])
		assert.Equal(t, "top", rep.Box["statement_track"])
		assert.Equal(t, "master ac094a3c8", rep.Binaries["A"])
		assert.Equal(t, "v2-before", rep.Binaries["B"])
		assert.Equal(t, "v2-evening", rep.Binaries["C"])
		assert.Equal(t, "v2-final 731614ee2", rep.Binaries["D"])
	})

	t.Run("LOAD-033 the chart has a row for every column of every area", func(t *testing.T) {
		t.Parallel()

		var row *chartRow
		for i := range rep.Chart {
			if r := &rep.Chart[i]; r.Area == "01-http-runs" && r.Config == "default" && r.Column == "D" {
				row = r
			}
		}

		require.NotNil(t, row)
		assert.Equal(t, "ok", row.Status)
		assert.Equal(t, "v2-final", row.Binary)
		assert.Equal(t, 3, row.Rounds)
		assert.InDelta(t, 500, row.Figures["max_load"].Median, 1e-9)
		assert.InDelta(t, 480, row.Figures["max_load"].Min, 1e-9)
		assert.InDelta(t, 40, row.Figures["statements_per_unit"].Median, 1e-9)
		assert.NotContains(t, row.Figures, "never_started")
	})

	t.Run("LOAD-033 a column that did not run is in the chart with the reason", func(t *testing.T) {
		t.Parallel()

		var row *chartRow
		for i := range rep.Chart {
			if r := &rep.Chart[i]; r.Area == "09-log-drains" && r.Column == "A" {
				row = r
			}
		}

		require.NotNil(t, row)
		assert.Contains(t, row.Status, "no receiver")
		assert.Empty(t, row.Figures)
	})

	t.Run("LOAD-033 the cells kept in the report are trimmed and the recorded cells are not", func(t *testing.T) {
		t.Parallel()

		cells := capacityCells()
		trimmed := buildCapacity(cells, nil, 8).Areas[0].Configs["default"].Cells["A"]

		assert.Nil(t, trimmed.Common)
		assert.Contains(t, trimmed.Steps[0].Latencies, "start")
		assert.NotContains(t, trimmed.Steps[0].Latencies, "stage_queued_to_claimed")
		assert.NotNil(t, cells[0].Common)
		assert.Contains(t, cells[0].Steps[0].Latencies, "stage_queued_to_claimed")
	})

	t.Run("LOAD-033 a noisy column marks the verdicts that read it", func(t *testing.T) {
		t.Parallel()

		cells := capacityCells()
		cells[3].MaxLoad, cells[3].Common.Latencies["start"] = 120, lat(20, 40)
		cells[4].MaxLoad, cells[4].Common.Latencies["start"] = 520, lat(20, 40)
		noisy := buildCapacity(cells, nil, 8)

		cfg := noisy.Areas[0].Configs["default"]

		assert.True(t, cfg.Columns["D"].Noisy)
		assert.Contains(t, cfg.Columns["D"].NoisyWhy, "max load")
		assert.True(t, cfg.VsA.Noisy)
	})
}

func TestRenderCapacityMarkdown(t *testing.T) {
	t.Parallel()

	rep := buildCapacity(capacityCells(), map[string]string{"master": "ac094a3c8", "v2-final": "731614ee2"}, 8)
	var out bytes.Buffer

	require.NoError(t, renderCapacityMarkdown(rep, &out))
	md := out.String()

	t.Run("LOAD-033 the report states the box so the figures read as relative", func(t *testing.T) {
		t.Parallel()

		assert.Contains(t, md, "4 vCPU and 8 GB")
		assert.Contains(t, md, "relative")
	})

	t.Run("LOAD-033 each area has a table with the four binaries and three comparisons", func(t *testing.T) {
		t.Parallel()

		assert.Contains(t, md, "## 01-http-runs")
		assert.Contains(t, md, "| Figure | A | B | C | D | D vs A | D vs B | D vs C |")
		assert.Contains(t, md, "| Max sustainable load | 200 | 300 | 400 | 500 (480 to 520) | +150% | +67% | +25% |")
		assert.Contains(t, md, "Tuned: DB_MAX_CONNS=200")
		assert.Contains(t, md, "| Verdict |")
		assert.Contains(t, md, "| Rounds measured |")
	})

	t.Run("LOAD-033 the summary lists every area and a skipped area says why", func(t *testing.T) {
		t.Parallel()

		assert.Contains(t, md, "## Summary")
		assert.Contains(t, md, "| Area | Unit | A max | B max | C max | D max | D vs A | D vs B | D vs C |")
		assert.Contains(t, md, "Log drain deliveries")
		assert.Contains(t, md, "not available: no receiver")
	})

	t.Run("LOAD-033 the cost summary compares statements and Postgres CPU per unit", func(t *testing.T) {
		t.Parallel()

		assert.Contains(t, md, "## Cost per unit at the common load")
		assert.Contains(t, md, "| Area | Statements A | Statements B | Statements C | Statements D | PG CPU ms A | PG CPU ms B | PG CPU ms C | PG CPU ms D |")
	})

	t.Run("LOAD-033 the step that broke each binary is named", func(t *testing.T) {
		t.Parallel()

		assert.Contains(t, md, "400: start p99 5384 ms")
	})

	t.Run("LOAD-033 extra figures of the cells get their own rows", func(t *testing.T) {
		t.Parallel()

		assert.Contains(t, md, "never_started (extra)")
	})

	t.Run("LOAD-033 the stage latencies of a start get their own rows", func(t *testing.T) {
		t.Parallel()

		assert.Contains(t, md, "Stage: queued to claimed")
	})

	t.Run("LOAD-033 the statement count is stated", func(t *testing.T) {
		t.Parallel()

		assert.Contains(t, md, "statements are counted per client round trip")
	})
}

func TestWriteCapacityNotes(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 the hand written notes follow the generated report", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "capacity-notes.md"), []byte("## Next improvements\n\n1. Fix the thing.\n"), 0o600))
		rep := buildCapacity(capacityCells(), nil, 8)

		require.NoError(t, writeCapacity(rep, filepath.Join(dir, "capacity.json"), filepath.Join(dir, "capacity.md")))

		md, err := os.ReadFile(filepath.Join(dir, "capacity.md"))
		require.NoError(t, err)
		assert.Contains(t, string(md), "## Next improvements")
		assert.Less(t, bytes.Index(md, []byte("## Summary")), bytes.Index(md, []byte("## Next improvements")))
		js, err := os.ReadFile(filepath.Join(dir, "capacity.json"))
		require.NoError(t, err)
		assert.Contains(t, string(js), `"max_load": 500`)
		assert.Contains(t, string(js), `"chart"`)
	})

	t.Run("LOAD-033 a report without notes is still written", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		rep := buildCapacity(capacityCells(), nil, 8)

		require.NoError(t, writeCapacity(rep, filepath.Join(dir, "capacity.json"), filepath.Join(dir, "capacity.md")))

		assert.FileExists(t, filepath.Join(dir, "capacity.md"))
	})
}

func TestRoundFigures(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a measured figure keeps five significant digits and whole numbers stay whole", func(t *testing.T) {
		t.Parallel()

		got, err := roundFigures(map[string]any{"cpu": 49.881784008640075, "n": 600, "load": 12.5, "nested": []float64{0.123456789}})

		require.NoError(t, err)
		assert.Contains(t, string(got), `"cpu": 49.882`)
		assert.Contains(t, string(got), `"n": 600`)
		assert.Contains(t, string(got), `"load": 12.5`)
		assert.Contains(t, string(got), "0.12346")
	})

	t.Run("LOAD-033 the written report is rounded", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		cells := capacityCells()
		cells[0].MaxUnitsPerSec = 194.123456789
		rep := buildCapacity(cells, nil, 8)

		require.NoError(t, writeCapacity(rep, filepath.Join(dir, "capacity.json"), filepath.Join(dir, "capacity.md")))

		js, err := os.ReadFile(filepath.Join(dir, "capacity.json"))
		require.NoError(t, err)
		assert.NotContains(t, string(js), "194.123456789")
		assert.Contains(t, string(js), "194.12")
	})
}

func TestFnum(t *testing.T) {
	t.Parallel()

	for v, want := range map[float64]string{0: "0", 0.456: "0.46", 12.34: "12.3", 123.4: "123", 12345.6: "12346", 50: "50", 1: "1"} {
		assert.Equal(t, want, fnum(v))
	}
}

// LOAD-033: one send resolves a page of waits, so the event area sends until all are resolved, and it
// stops when a send resolves none.
func TestSendUntilResolved(t *testing.T) {
	t.Parallel()
	refused := errors.New("refused")
	for _, tc := range []struct {
		name     string
		want     int
		answers  []int
		err      error
		resolved int
		sends    int
	}{
		{name: "one page", want: 1000, answers: []int{1000}, resolved: 1000, sends: 1},
		{name: "two pages", want: 1500, answers: []int{1000, 500}, resolved: 1500, sends: 2},
		{name: "waits that cannot be resolved", want: 1500, answers: []int{1000, 0}, resolved: 1000, sends: 2},
		{name: "nothing waits", want: 0},
		{name: "a refused send", want: 1500, answers: []int{1000}, err: refused, resolved: 1000, sends: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			resolved, sends, err := sendUntilResolved(tc.want, func() (int, error) {
				calls++
				if calls > len(tc.answers) {
					return 0, tc.err
				}
				return tc.answers[calls-1], nil
			})
			require.ErrorIs(t, err, tc.err)
			assert.Equal(t, tc.resolved, resolved)
			assert.Equal(t, tc.sends, sends)
		})
	}
}

func TestWorkflowShapeSaves(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-043 a run with a sleep saves its steps, the sleep and the step after it", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, 12, workflowShape{steps: 10, nap: time.Second}.saves())
	})

	t.Run("LOAD-043 a run with no sleep saves only its steps", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, 50, workflowShape{steps: 50}.saves())
	})
}
