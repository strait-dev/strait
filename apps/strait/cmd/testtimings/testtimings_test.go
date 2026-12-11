package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const events = `not an event
{"Action":"start","Package":"strait/internal/a"}
{"Action":"run","Package":"strait/internal/a","Test":"TestOne"}
{"Action":"pass","Package":"strait/internal/a","Test":"TestOne/sub","Elapsed":1.0}
{"Action":"pass","Package":"strait/internal/a","Test":"TestOne","Elapsed":1.24}
{"Action":"skip","Package":"strait/internal/a","Test":"TestTwo","Elapsed":0}
{"Action":"pass","Package":"strait/internal/a","Elapsed":2.5}
{"Action":"start","Package":"strait/internal/none"}
{"Action":"skip","Package":"strait/internal/none","Elapsed":0}
`

func TestRecordWritesTheTimingReport(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	input := filepath.Join(dir, "run.jsonl")
	out := filepath.Join(dir, "timings.json")
	require.NoError(t, os.WriteFile(input, []byte(events), 0o600))
	args := []string{"record", "-suite", "unit", "-cpus", "4", "-out", out, input}

	require.NoError(t, run(args, &bytes.Buffer{}))
	report, err := loadReport(out)
	require.NoError(t, err)

	t.Run("TOOL-070 the report holds every package and each top-level test that takes time", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, Report{Suites: map[string]Suite{"unit": {CPUs: 4, Packages: map[string]Package{
			"strait/internal/a": {Seconds: 2.5, Tests: map[string]float64{"TestOne": 1.2}},
		}}}}, report)
	})

	t.Run("TOOL-070 a new record replaces the suite unless it merges", func(t *testing.T) {
		t.Parallel()

		other := filepath.Join(dir, "other.jsonl")
		require.NoError(t, os.WriteFile(other, []byte(`{"Action":"pass","Package":"strait/internal/b","Elapsed":3}`+"\n"), 0o600))
		merged := filepath.Join(dir, "merged.json")
		data, err := os.ReadFile(out)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(merged, data, 0o600))

		require.NoError(t, run([]string{"record", "-suite", "unit", "-merge", "-out", merged, other}, &bytes.Buffer{}))
		both, err := loadReport(merged)
		require.NoError(t, err)
		assert.Len(t, both.Suites["unit"].Packages, 2)

		require.NoError(t, run([]string{"record", "-suite", "unit", "-out", merged, other}, &bytes.Buffer{}))
		one, err := loadReport(merged)
		require.NoError(t, err)
		assert.Len(t, one.Suites["unit"].Packages, 1)
	})
}

func TestRecordRefusesAnUnusableRun(t *testing.T) {
	t.Parallel()
	tests := map[string]struct{ events, want string }{
		"a failed package":          {`{"Action":"fail","Package":"strait/internal/a","Elapsed":1}`, "failed packages: strait/internal/a"},
		"a run that did not finish": {`{"Action":"run","Package":"strait/internal/a","Test":"TestOne"}`, "did not finish"},
	}
	for name, tc := range tests {
		t.Run("TOOL-070 "+name+" is refused", func(t *testing.T) {
			t.Parallel()
			err := ReadEvents(strings.NewReader(tc.events), map[string]Package{})

			require.ErrorContains(t, err, tc.want)
		})
	}
}

func packagesOf(shards []Shard) []string {
	var names []string
	for _, s := range shards {
		names = append(names, s.Packages...)
	}
	return names
}

func TestPlanFillsAFixedNumberOfShards(t *testing.T) {
	t.Parallel()
	timed := map[string]Package{
		"strait/internal/big":   {Seconds: 250},
		"strait/internal/mid":   {Seconds: 120},
		"strait/internal/small": {Seconds: 100},
		"strait/internal/tiny":  {Seconds: 20},
	}
	want := []string{
		"strait/internal/big", "strait/internal/mid", "strait/internal/small",
		"strait/internal/tiny", "strait/internal/untimed",
	}

	shards := Plan(timed, want, 2, 1)

	t.Run("TOOL-071 every package, one with no timing included, is in exactly one shard", func(t *testing.T) {
		t.Parallel()
		assert.ElementsMatch(t, want, packagesOf(shards))
	})
	t.Run("TOOL-071 the shards are balanced and never more than asked for", func(t *testing.T) {
		t.Parallel()
		require.Len(t, shards, 2)
		assert.InDelta(t, 270, shards[0].Seconds, 0.01)
		assert.InDelta(t, 250, shards[1].Seconds, 0.01)
		assert.Len(t, Plan(timed, []string{"strait/internal/big"}, 5, 1), 1)
	})
	t.Run("TOOL-071 a shard that tests packages at once ends no sooner than its longest", func(t *testing.T) {
		t.Parallel()
		one := Plan(timed, nil, 1, 4)
		require.Len(t, one, 1)
		assert.InDelta(t, 250, one[0].Seconds, 0.01)
		alike := map[string]Package{"a": {Seconds: 100}, "b": {Seconds: 100}, "c": {Seconds: 100}, "d": {Seconds: 100}}
		assert.InDelta(t, 200, Plan(alike, nil, 1, 2)[0].Seconds, 0.01)
	})
	t.Run("TOOL-071 a plan of no shards is refused", func(t *testing.T) {
		t.Parallel()
		err := run([]string{"plan", "-suite", "integration", "-timings", "x.json", "-shards", "0"}, &bytes.Buffer{})
		require.ErrorContains(t, err, "at least 1")
	})
}

func TestTheCheckedInTimingsPlanShortShards(t *testing.T) {
	t.Parallel()
	// The counts ci.yml asks for. The race detector at least doubles the times,
	// so its shards must be half as long.
	for name, tc := range map[string]struct {
		shards string
		limit  time.Duration
	}{
		"the integration suite":             {"1", 8 * time.Minute},
		"the integration suite under -race": {"3", 4 * time.Minute},
	} {
		t.Run("TOOL-072 "+name+" fits its shards", func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			require.NoError(t, run([]string{
				"plan", "-suite", "integration", "-shards", tc.shards, "-parallel", "2",
				"-timings", "../../../../.github/test-timings.json",
			}, &out))
			var shards []Shard
			require.NoError(t, json.Unmarshal(out.Bytes(), &shards))
			require.NotEmpty(t, shards)
			for _, s := range shards {
				assert.LessOrEqual(t, s.Seconds, tc.limit.Seconds(), s.Name)
			}
		})
	}
}
