package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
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
		assert.Equal(t, Report{Suites: map[string]Suite{"unit": {CPUs: 4, Packages: map[string]Package{
			"strait/internal/a": {Seconds: 2.5, Tests: map[string]float64{"TestOne": 1.2}},
		}}}}, report)
	})

	t.Run("TOOL-070 a new record replaces the suite unless it merges", func(t *testing.T) {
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

// selects reports whether the shard runs a top-level test of pkg, as go test
// reads -run and -skip.
func selects(t *testing.T, s Shard, pkg, test string) bool {
	t.Helper()
	found := false
	for _, p := range s.Packages {
		found = found || p == pkg
	}
	if !found {
		return false
	}
	if s.Run != "" && !regexp.MustCompile(s.Run).MatchString(test) {
		return false
	}
	return s.Skip == "" || !regexp.MustCompile(s.Skip).MatchString(test)
}

func TestPlanRunsEveryTestOnce(t *testing.T) {
	t.Parallel()
	timed := map[string]Package{
		"strait/internal/big": {Seconds: 250, Tests: map[string]float64{
			"TestA": 90, "TestAB": 60, "TestC": 50, "TestD": 30, "TestE": 10,
		}},
		"strait/internal/mid":   {Seconds: 70, Tests: map[string]float64{"TestMid": 70}},
		"strait/internal/small": {Seconds: 20, Tests: map[string]float64{"TestSmall": 20}},
	}
	want := []string{"strait/internal/big", "strait/internal/mid", "strait/internal/small", "strait/internal/untimed"}

	shards := Plan(timed, want, 100)

	runs := func(pkg, test string) int {
		n := 0
		for _, s := range shards {
			if selects(t, s, pkg, test) {
				n++
			}
		}
		return n
	}
	t.Run("TOOL-071 every test of a split package runs in exactly one shard", func(t *testing.T) {
		for test := range timed["strait/internal/big"].Tests {
			assert.Equal(t, 1, runs("strait/internal/big", test), test)
		}
	})
	t.Run("TOOL-071 a test with no timing runs once", func(t *testing.T) {
		assert.Equal(t, 1, runs("strait/internal/big", "TestAddedAfterTheReport"))
	})
	t.Run("TOOL-071 a package with no timing is planned", func(t *testing.T) {
		assert.Equal(t, 1, runs("strait/internal/untimed", "TestAnything"))
	})
	t.Run("TOOL-071 no shard is over the target", func(t *testing.T) {
		for _, s := range shards {
			assert.LessOrEqual(t, s.Seconds, 100.0, s.Name)
		}
		assert.Len(t, shards, 5, "three parts of the big package and two groups")
	})
}

func TestPlanKeepsATestLongerThanTheTargetAlone(t *testing.T) {
	t.Parallel()
	timed := map[string]Package{"strait/internal/big": {Seconds: 200, Tests: map[string]float64{
		"TestHuge": 150, "TestA": 25, "TestB": 25,
	}}}

	shards := Plan(timed, nil, 100)

	t.Run("TOOL-071 only a single test can be over the target", func(t *testing.T) {
		require.Len(t, shards, 2)
		assert.InDelta(t, 150, shards[0].Seconds, 0.01)
		assert.True(t, selects(t, shards[0], "strait/internal/big", "TestHuge"))
		assert.InDelta(t, 50, shards[1].Seconds, 0.01)
	})
}

// shardLimit is the longest a release CI test shard may be on a 4 core runner.
const shardLimit = 8 * time.Minute

func TestTheCheckedInTimingsPlanShortShards(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	require.NoError(t, run([]string{
		"plan", "-suite", "integration", "-target", shardLimit.String(),
		"-timings", "../../../../.github/test-timings.json",
	}, &out))
	var shards []Shard
	require.NoError(t, json.Unmarshal(out.Bytes(), &shards))

	t.Run("TOOL-072 the integration suite plans no shard over 8 minutes", func(t *testing.T) {
		require.NotEmpty(t, shards)
		for _, s := range shards {
			assert.LessOrEqual(t, s.Seconds, shardLimit.Seconds(), s.Name)
		}
	})
}
