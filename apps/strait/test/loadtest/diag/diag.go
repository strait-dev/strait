// Package diag records what a load run does to Postgres and to the server:
// which wait events the sessions sit in, which statements run and how often per
// run, and the server's pprof profiles. It attaches to a database and a server
// that are already running, so any harness (the system bench, a loadtest, a
// hand run) can use it, and the loaddiag command applies it to one by hand.
//
// A harness calls Start when the measured window opens and Stop when it closes:
//
//	session, err := diag.Start(ctx, diag.Config{DSN: dsn, StatementsDSN: adminDSN, PprofURL: server.URL, PprofSecret: secret})
//	... run the load ...
//	report, err := session.Stop(ctx, runs)
//	err = report.WriteFiles(dir, "a-http-fast-300__v2__r1")
//
// Statement counts are read as the change of pg_stat_statements between Start and
// Stop, so the harness's own statistics (and its reset, if any) are untouched.
package diag

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// Marker tags the queries diag sends, so the statement table leaves them out.
const Marker = "/* loaddiag */"

// Defaults for the zero Config.
const (
	DefaultSampleEvery = 50 * time.Millisecond
	DefaultTopN        = 25
	DefaultCPUSeconds  = 20
	DefaultCPUDelay    = 5 * time.Second
)

// Config says what to watch. Only DSN is required; each part is skipped when its
// setting is empty.
type Config struct {
	// DSN is the database under load. Wait events are sampled from the sessions
	// connected to it, and the statement table keeps the statements run on it.
	DSN string
	// StatementsDSN is a database that has the pg_stat_statements extension
	// created. The view lives in the one database where CREATE EXTENSION ran,
	// which is often not the one under load. Empty means DSN.
	StatementsDSN string
	// SampleEvery is the wait-event sampling interval. Zero means 50 ms.
	SampleEvery time.Duration
	// TopN is how many rows each ranked table keeps. Zero means 25.
	TopN int
	// IgnoreMarkers are substrings; a statement that holds one is left out of the
	// statement table and of the wait samples. Marker is always ignored.
	IgnoreMarkers []string

	// PprofURL is the server's base URL; empty skips the profiles. The server
	// needs STRAIT_PROFILING_ENABLED=true and a STRAIT_PROFILING_SECRET.
	PprofURL string
	// PprofSecret is sent as X-Internal-Secret.
	PprofSecret string
	// CPUSeconds is the CPU profile length, at most 30. Zero means 20.
	CPUSeconds int
	// CPUDelay is how long after Start the CPU profile begins, so it covers the
	// steady state and not the ramp. Zero means 5 s.
	CPUDelay time.Duration
	// TopFunctions is how many functions of each profile the report lists, by
	// running `go tool pprof -top` when go is on the PATH. Zero means 20.
	TopFunctions int
}

func (c Config) withDefaults() Config {
	if c.SampleEvery <= 0 {
		c.SampleEvery = DefaultSampleEvery
	}
	if c.TopN <= 0 {
		c.TopN = DefaultTopN
	}
	if c.CPUSeconds <= 0 {
		c.CPUSeconds = DefaultCPUSeconds
	}
	if c.CPUDelay <= 0 {
		c.CPUDelay = DefaultCPUDelay
	}
	if c.TopFunctions <= 0 {
		c.TopFunctions = 20
	}
	if c.StatementsDSN == "" {
		c.StatementsDSN = c.DSN
	}
	c.IgnoreMarkers = append([]string{Marker}, c.IgnoreMarkers...)
	return c
}

// Session is one measured window.
type Session struct {
	cfg      Config
	database string
	started  time.Time

	sampler  *sampler
	before   statementSnapshot
	stmtsErr error
	prof     *profiler
	stopOnce sync.Once
}

// Start opens the window: it snapshots the statement counters, starts the wait
// sampler and schedules the CPU profile. A part that cannot start (no
// pg_stat_statements, no profiling endpoint) is recorded in the report's Notes
// and does not fail the session.
func Start(ctx context.Context, cfg Config) (*Session, error) {
	if cfg.DSN == "" {
		return nil, errors.New("diag: DSN is required")
	}
	cfg = cfg.withDefaults()
	conn, err := pgx.Connect(ctx, cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("diag: connect to the database under load: %w", err)
	}
	database := conn.Config().Database
	s := &Session{cfg: cfg, database: database, started: time.Now()}
	s.before, s.stmtsErr = takeStatementSnapshot(ctx, cfg.StatementsDSN, database, cfg.IgnoreMarkers)
	s.sampler = startSampler(ctx, conn, cfg, database)
	if cfg.PprofURL != "" {
		s.prof = startProfiler(ctx, cfg)
	}
	return s, nil
}

// Stop closes the window and returns the report. runs is how many runs the
// window created; per-run figures divide by it, and zero leaves them at zero.
func (s *Session) Stop(ctx context.Context, runs int) (*Report, error) {
	var report *Report
	var err error
	s.stopOnce.Do(func() {
		report, err = s.stop(ctx, runs)
	})
	if report == nil && err == nil {
		err = errors.New("diag: session already stopped")
	}
	return report, err
}

func (s *Session) stop(ctx context.Context, runs int) (*Report, error) {
	window := time.Since(s.started)
	waits := s.sampler.stop()
	r := &Report{
		Database: s.database,
		Window:   window.Seconds(),
		Runs:     runs,
		Waits:    waits.summary(s.cfg.TopN),
	}
	r.Notes = append(r.Notes, waits.notes...)
	if s.stmtsErr != nil {
		r.Notes = append(r.Notes, "statements: "+s.stmtsErr.Error())
	} else {
		after, err := takeStatementSnapshot(ctx, s.cfg.StatementsDSN, s.database, s.cfg.IgnoreMarkers)
		if err != nil {
			r.Notes = append(r.Notes, "statements: "+err.Error())
		} else {
			r.Statements = statementDelta(s.before, after, runs)
		}
	}
	if s.prof != nil {
		r.Profiles, r.Notes = s.prof.finish(ctx, r.Notes)
	}
	return r, nil
}

// ignored reports whether a statement text holds one of the ignore markers.
func ignored(query string, markers []string) bool {
	for _, m := range markers {
		if strings.Contains(query, m) {
			return true
		}
	}
	return false
}
