package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sampleResult(binary string, round int, completedPerSec, startP99 float64) result {
	return result{
		Scenario:         "a-http-fast",
		Binary:           binary,
		Round:            round,
		VCPU:             4,
		Accepted:         1000,
		TriggersPerSec:   1000,
		CompletedPerSec:  completedPerSec,
		RunsCompleted:    1000,
		StatementsPerRun: 12,
		Latencies: map[string]latency{
			"trigger_to_start": {N: 1000, P50: startP99 / 4, P99: startP99},
		},
	}
}

func rowByName(t *testing.T, s scenarioSummary, name string) rowSummary {
	t.Helper()
	for _, r := range s.Rows {
		if r.Name == name {
			return r
		}
	}
	require.Failf(t, "row not found", "no row %q", name)
	return rowSummary{}
}

func TestBuildSummary(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a figure is the median of its rounds", func(t *testing.T) {
		t.Parallel()

		got := buildSummary([]result{
			sampleResult("master", 1, 400, 100),
			sampleResult("master", 2, 500, 100),
			sampleResult("master", 3, 900, 100),
			sampleResult("v2", 1, 600, 100),
		})

		require.Len(t, got.Scenarios, 1)
		row := rowByName(t, got.Scenarios[0], "runs completed per second")
		assert.InDelta(t, 500, row.Values["master"], 0.001)
		assert.InDelta(t, 600, row.Values["v2"], 0.001)
	})

	t.Run("LOAD-033 the baseline is master when it is present", func(t *testing.T) {
		t.Parallel()

		got := buildSummary([]result{sampleResult("v2", 1, 600, 100), sampleResult("master", 1, 500, 100)})

		assert.Equal(t, "master", got.Baseline)
		assert.Equal(t, []string{"master", "v2"}, got.Binaries)
	})

	t.Run("LOAD-033 a throughput drop over the threshold is a finding", func(t *testing.T) {
		t.Parallel()

		got := buildSummary([]result{sampleResult("master", 1, 500, 100), sampleResult("v2", 1, 350, 100)})

		require.Len(t, got.Findings, 1)
		assert.Equal(t, "runs completed per second", got.Findings[0].Metric)
		assert.InDelta(t, -30, got.Findings[0].ChangePct, 0.001)
	})

	t.Run("LOAD-033 a latency rise over the threshold is a finding and a fall is not", func(t *testing.T) {
		t.Parallel()

		slower := buildSummary([]result{sampleResult("master", 1, 500, 100), sampleResult("v2", 1, 500, 300)})
		faster := buildSummary([]result{sampleResult("master", 1, 500, 300), sampleResult("v2", 1, 500, 100)})

		assert.NotEmpty(t, slower.Findings)
		for _, f := range slower.Findings {
			assert.Contains(t, f.Metric, "trigger to start")
		}
		assert.Empty(t, faster.Findings)
	})

	t.Run("LOAD-033 a latency rise under the absolute floor is noise", func(t *testing.T) {
		t.Parallel()

		got := buildSummary([]result{sampleResult("master", 1, 500, 2), sampleResult("v2", 1, 500, 4)})

		assert.Empty(t, got.Findings)
	})

	t.Run("LOAD-033 a failed run is left out of the medians and named", func(t *testing.T) {
		t.Parallel()

		broken := sampleResult("v2", 1, 0, 0)
		broken.Notes = []string{"failed: the server did not start"}

		got := buildSummary([]result{sampleResult("master", 1, 500, 100), broken})

		require.Len(t, got.Scenarios, 1)
		row := rowByName(t, got.Scenarios[0], "runs completed per second")
		_, hasV2 := row.Values["v2"]
		assert.False(t, hasV2)
		assert.Contains(t, got.Scenarios[0].Failed["v2"][0], "the server did not start")
	})

	t.Run("LOAD-033 a baseline that did not start a run it was asked to is a finding for the baseline side", func(t *testing.T) {
		t.Parallel()

		stalled := sampleResult("master", 1, 0, 0)
		stalled.Values = map[string]float64{"stalled": 1}
		stalled.Latencies = nil

		got := buildSummary([]result{stalled, sampleResult("v2", 1, 500, 100)})

		row := rowByName(t, got.Scenarios[0], "stalled")
		assert.InDelta(t, 1, row.Values["master"], 0.001)
		assert.Empty(t, got.Findings)
	})
}

func TestSpread(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 rounds that differ widely show their range", func(t *testing.T) {
		t.Parallel()

		got := buildSummary([]result{
			sampleResult("master", 1, 10, 100),
			sampleResult("master", 2, 400, 100),
			sampleResult("master", 3, 300, 100),
		})
		row := rowByName(t, got.Scenarios[0], "runs completed per second")

		assert.Equal(t, " (10.0 to 400.0)", spread(row, "master"))
	})

	t.Run("LOAD-033 rounds that agree show no range", func(t *testing.T) {
		t.Parallel()

		got := buildSummary([]result{sampleResult("master", 1, 300, 100), sampleResult("master", 2, 310, 100)})
		row := rowByName(t, got.Scenarios[0], "runs completed per second")

		assert.Empty(t, spread(row, "master"))
	})
}

func TestRenderReport(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 the report reads the result files and prints tables and findings", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		for _, r := range []result{sampleResult("master", 1, 500, 100), sampleResult("v2", 1, 350, 100)} {
			data, err := json.Marshal(r)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, r.Scenario+"__"+r.Binary+"__r1.json"), data, 0o600))
		}
		var out bytes.Buffer

		require.NoError(t, renderReport(dir, &out))

		text := out.String()
		assert.Contains(t, text, "| Metric | master | v2 | Change |")
		assert.Contains(t, text, "runs completed per second")
		assert.Contains(t, text, "v2 slower than master")
		assert.Contains(t, text, "-30.0%")
	})

	t.Run("LOAD-033 an empty directory is an error", func(t *testing.T) {
		t.Parallel()

		var out bytes.Buffer

		assert.Error(t, renderReport(t.TempDir(), &out))
	})
}
