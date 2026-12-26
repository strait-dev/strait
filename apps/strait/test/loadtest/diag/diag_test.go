package diag

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizeDropsCommentsAndCollapsesWhitespace(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "SELECT 1 FROM runs WHERE id = $1", Normalize("/* sysbench */\n  SELECT 1\n\tFROM runs  WHERE id = $1 "))
	assert.Equal(t, "SELECT 1", Normalize("/* a */ /* b */ SELECT 1"))
	long := Normalize("SELECT " + strings.Repeat("x", 400))
	assert.LessOrEqual(t, len(long), 163)
	assert.True(t, strings.HasSuffix(long, "..."))
}

func TestShapeNamesTheVerbAndTable(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"BEGIN":                             "TX BEGIN",
		"COMMIT":                            "TX COMMIT",
		"SAVEPOINT s1":                      "TX SAVEPOINT",
		"SET LOCAL app.project_id = $1":     "SESSION SET",
		"select set_config($1, $2, true)":   "CALL set_config",
		"SELECT pgque.receive($1, $2, $3)":  "CALL pgque.receive",
		"INSERT INTO runs (id) VALUES ($1)": "INSERT runs",
		"INSERT INTO public.usage_daily (a) VALUES ($1) ON CONFLICT (a) DO UPDATE SET b = 1": "INSERT usage_daily",
		"UPDATE runs SET state = $1 WHERE id = $2":                                           "UPDATE runs",
		"WITH moved AS (UPDATE run_steps SET a = 1 RETURNING id) SELECT id FROM moved":       "UPDATE run_steps",
		"DELETE FROM cost_reservations WHERE id = $1":                                        "DELETE cost_reservations",
		"SELECT id FROM jobs WHERE id = $1 FOR UPDATE":                                       "SELECT jobs",
		"WITH x AS (SELECT 1) SELECT a FROM runs FOR UPDATE SKIP LOCKED":                     "SELECT runs",
		"SELECT 1":                                   "SELECT (no table)",
		"/* tag */ UPDATE \"runs\" SET a = 1":        "UPDATE runs",
		"SELECT count(*) FROM runs WHERE state = $1": "SELECT runs",
		"SELECT EXISTS (SELECT 1 FROM audit_signing_keys k WHERE k.project_id = $1)":                   "SELECT audit_signing_keys",
		"SELECT * FROM pgque\".\"queue":                                                                "SELECT pgque.queue",
		"WITH added AS (SELECT 1), removed AS (DELETE FROM a RETURNING id) SELECT * FROM added":        "DELETE a",
		"WITH input AS (SELECT * FROM unnest($1::text[])) SELECT i.a FROM input i JOIN jobs j ON true": "SELECT jobs",
		"SELECT * FROM unnest($1::int[])":                                                              "SELECT unnest",
		"":                                                                                             "(empty)",
		"VACUUM runs":                                                                                  "VACUUM",
	}
	for query, want := range cases {
		assert.Equal(t, want, Shape(query), query)
	}
}

func TestStatementDeltaSubtractsTheStartAndIgnoresTheUnchanged(t *testing.T) {
	t.Parallel()
	before := statementSnapshot{
		{queryID: "1"}: {query: "UPDATE runs SET a = $1", calls: 10, totalMs: 5, rows: 10, wal: 100},
		{queryID: "2"}: {query: "SELECT 1 FROM jobs", calls: 4, totalMs: 1},
	}
	after := statementSnapshot{
		{queryID: "1"}:                 {query: "UPDATE runs SET a = $1", calls: 30, totalMs: 25, rows: 30, wal: 500},
		{queryID: "2"}:                 {query: "SELECT 1 FROM jobs", calls: 4, totalMs: 1},
		{queryID: "3"}:                 {query: "INSERT INTO runs (id) VALUES ($1)", calls: 20, totalMs: 10, rows: 20, wal: 900},
		{queryID: "1", toplevel: true}: {query: "UPDATE runs SET a = $1", calls: 5, totalMs: 5},
	}
	got := statementDelta(before, after, 10)
	require.Len(t, got, 2)
	// Two entries with the same text (nested and top level) are one statement.
	assert.Equal(t, "UPDATE runs SET a = $1", got[0].Query)
	assert.Equal(t, int64(25), got[0].Calls)
	assert.InDelta(t, 2.5, got[0].CallsPerRun, 1e-9)
	assert.InDelta(t, 1.0, got[0].MeanMs, 1e-9)
	assert.Equal(t, int64(400), got[0].WALBytes)
	assert.Equal(t, "INSERT runs", got[1].Shape)
	assert.InDelta(t, 2.0, got[1].CallsPerRun, 1e-9)
}

func TestStatementDeltaWithoutRunsLeavesPerRunFiguresAtZero(t *testing.T) {
	t.Parallel()
	got := statementDelta(statementSnapshot{}, statementSnapshot{{queryID: "1"}: {query: "SELECT 1", calls: 3, totalMs: 3}}, 0)
	require.Len(t, got, 1)
	assert.Zero(t, got[0].CallsPerRun)
	assert.Equal(t, int64(3), got[0].Calls)
}

func TestShapesGroupStatementsAndSumTheirCallsPerRun(t *testing.T) {
	t.Parallel()
	rows := Shapes([]Statement{
		{Shape: "UPDATE runs", Calls: 10, CallsPerRun: 1},
		{Shape: "UPDATE runs", Calls: 20, CallsPerRun: 2},
		{Shape: "TX COMMIT", Calls: 5, CallsPerRun: 0.5},
	})
	require.Len(t, rows, 2)
	assert.Equal(t, "UPDATE runs", rows[0].Shape)
	assert.Equal(t, 2, rows[0].Statements)
	assert.InDelta(t, 3.0, rows[0].CallsPerRun, 1e-9)
}

func TestCompareLinesUpShapesAcrossBinariesAndRanksTheIncrease(t *testing.T) {
	t.Parallel()
	a := &Report{Label: "master", Runs: 100, Statements: []Statement{
		{Query: "INSERT INTO job_runs (a) VALUES ($1)", Shape: "INSERT job_runs", CallsPerRun: 1},
		{Query: "UPDATE runs SET a = $1", Shape: "UPDATE runs", CallsPerRun: 2},
	}}
	b := &Report{Label: "v2", Runs: 100, Statements: []Statement{
		{Query: "UPDATE runs SET a = $1", Shape: "UPDATE runs", CallsPerRun: 2},
		{Query: "UPDATE usage_daily SET a = $1", Shape: "UPDATE usage_daily", CallsPerRun: 3},
	}}
	out := Compare(a, b)
	assert.Contains(t, out, "statements per run: 3.0 against 5.0 (+2.0)")
	shapeSection, _, _ := strings.Cut(out, "-- by statement text")
	assert.Less(t, strings.Index(shapeSection, "UPDATE usage_daily"), strings.Index(shapeSection, "INSERT job_runs"),
		"the largest increase is listed first")
	assert.Contains(t, out, "UPDATE runs SET a = $1")
	assert.Contains(t, out, "+3.00")
	assert.Contains(t, out, "-1.00")
}

func TestReportFilesRoundTrip(t *testing.T) {
	t.Parallel()
	r := &Report{
		Database: "db", Window: 12.5, Runs: 7,
		Waits:      WaitSummary{Ticks: 3, States: map[string]int{"active": 2}, Waits: []WaitRow{{Key: "Lock:transactionid", Samples: 2, Share: 1}}},
		Statements: []Statement{{Query: "SELECT 1", Shape: "SELECT (no table)", Calls: 7, CallsPerRun: 1}},
		Profiles:   []Profile{{Name: "cpu", Data: []byte("pb")}},
		Notes:      []string{"a note"},
	}
	dir := t.TempDir()
	paths, err := r.WriteFiles(filepath.Join(dir, "out"), "lbl")
	require.NoError(t, err)
	assert.Len(t, paths, 3)
	back, err := ReadReport(filepath.Join(dir, "out", "lbl.diag.json"))
	require.NoError(t, err)
	assert.Equal(t, "lbl", back.Label)
	assert.Equal(t, r.Statements, back.Statements)
	assert.Equal(t, r.Waits, back.Waits)
	assert.Empty(t, back.Profiles[0].Data, "profile bytes stay out of the JSON")
	data, err := os.ReadFile(filepath.Join(dir, "out", "lbl.cpu.pb.gz"))
	require.NoError(t, err)
	assert.Equal(t, "pb", string(data))
	text, err := os.ReadFile(filepath.Join(dir, "out", "lbl.diag.txt"))
	require.NoError(t, err)
	assert.Contains(t, string(text), "Lock:transactionid")
	assert.Contains(t, string(text), "note: a note")
}

func TestProfileFetchRetriesAThrottledAnswerAndSendsTheSecret(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "s3cret", r.Header.Get("X-Internal-Secret"))
		assert.Equal(t, "/debug/pprof/allocs", r.URL.Path)
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write([]byte("profile"))
	}))
	t.Cleanup(server.Close)
	p := &profiler{cfg: Config{PprofURL: server.URL, PprofSecret: "s3cret"}.withDefaults(), client: server.Client(), retryWait: time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	data, err := p.fetch(ctx, "allocs")
	require.NoError(t, err)
	assert.Equal(t, "profile", string(data))
	assert.Equal(t, int32(3), calls.Load())
}

func TestProfileFetchStopsAtARefusal(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, "invalid or missing profiling secret", http.StatusUnauthorized)
	}))
	t.Cleanup(server.Close)
	p := &profiler{cfg: Config{PprofURL: server.URL}.withDefaults(), client: server.Client(), retryWait: time.Millisecond}
	_, err := p.fetch(context.Background(), "mutex")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
	assert.Equal(t, int32(1), calls.Load(), "an authentication failure is not retried")
}

func TestStartRequiresADSN(t *testing.T) {
	t.Parallel()
	_, err := Start(context.Background(), Config{})
	require.Error(t, err)
}

func TestFromEnvIsOffWithoutADirectory(t *testing.T) {
	t.Setenv(EnvDir, "")
	env, ok := FromEnv()
	assert.False(t, ok)
	assert.Nil(t, env.ServerSettings(), "a harness merges the server settings whether or not the diagnostics are on")
}

func TestFromEnvReadsTheSettingsAndBuildsTheServerAndSessionConfig(t *testing.T) {
	t.Setenv(EnvDir, "/out")
	t.Setenv(EnvSecret, "")
	t.Setenv(EnvSample, "20ms")
	t.Setenv(EnvCPUSeconds, "12")
	t.Setenv(EnvNoProfiles, "")
	env, ok := FromEnv()
	require.True(t, ok)
	assert.Equal(t, "/out", env.Dir)
	assert.Equal(t, 20*time.Millisecond, env.SampleEvery)
	assert.Equal(t, 12, env.CPUSeconds)
	settings := env.ServerSettings()
	assert.Equal(t, "true", settings["STRAIT_PROFILING_ENABLED"])
	assert.GreaterOrEqual(t, len(settings["STRAIT_PROFILING_SECRET"]), 16, "the server refuses a shorter profiling secret")
	cfg := env.Config("dsn", "admin", "http://server")
	assert.Equal(t, "http://server", cfg.PprofURL)
	assert.Equal(t, settings["STRAIT_PROFILING_SECRET"], cfg.PprofSecret)

	t.Setenv(EnvNoProfiles, "1")
	env, _ = FromEnv()
	assert.Nil(t, env.ServerSettings())
	assert.Empty(t, env.Config("dsn", "admin", "http://server").PprofURL)
}
