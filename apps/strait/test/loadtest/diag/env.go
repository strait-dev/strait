package diag

import (
	"context"
	"os"
	"strconv"
	"time"
)

// Environment variables a harness reads through FromEnv, so a person turns the
// diagnostics on for a run without a code change.
const (
	// EnvDir enables the diagnostics and names the directory the files go to.
	EnvDir = "LOADDIAG_DIR"
	// EnvSecret is the profiling secret given to the server and used to fetch the
	// profiles. Default "loaddiag-profiling-secret".
	EnvSecret = "LOADDIAG_SECRET"
	// EnvSample is the wait sampling interval, a Go duration. Default 50ms.
	EnvSample = "LOADDIAG_SAMPLE"
	// EnvCPUSeconds is the CPU profile length in seconds. Default 20.
	EnvCPUSeconds = "LOADDIAG_CPU_SECONDS"
	// EnvNoProfiles skips the pprof capture when set to a non-empty value.
	EnvNoProfiles = "LOADDIAG_NO_PROFILES"
)

const defaultSecret = "loaddiag-profiling-secret"

// Env is the diagnostics a run asked for through the environment.
type Env struct {
	Dir         string
	Secret      string
	SampleEvery time.Duration
	CPUSeconds  int
	NoProfiles  bool
}

// FromEnv reads the settings; the bool is false when EnvDir is unset.
func FromEnv() (Env, bool) {
	dir := os.Getenv(EnvDir)
	if dir == "" {
		return Env{}, false
	}
	e := Env{Dir: dir, Secret: os.Getenv(EnvSecret), NoProfiles: os.Getenv(EnvNoProfiles) != ""}
	if e.Secret == "" {
		e.Secret = defaultSecret
	}
	if d, err := time.ParseDuration(os.Getenv(EnvSample)); err == nil {
		e.SampleEvery = d
	}
	if n, err := strconv.Atoi(os.Getenv(EnvCPUSeconds)); err == nil {
		e.CPUSeconds = n
	}
	return e, true
}

// ServerSettings are the Strait settings that serve the profiles; merge them
// into the server's environment before it starts. The zero Env, which is what
// FromEnv returns when the diagnostics are off, has none.
func (e Env) ServerSettings() map[string]string {
	if e.Dir == "" || e.NoProfiles {
		return nil
	}
	return map[string]string{
		"STRAIT_PROFILING_ENABLED": "true",
		"STRAIT_PROFILING_SECRET":  e.Secret,
	}
}

// Config is the session settings for a database and a server. statementsDSN is
// the database that holds pg_stat_statements.
func (e Env) Config(dsn, statementsDSN, serverURL string) Config {
	cfg := Config{DSN: dsn, StatementsDSN: statementsDSN, SampleEvery: e.SampleEvery, CPUSeconds: e.CPUSeconds}
	if !e.NoProfiles {
		cfg.PprofURL = serverURL
		cfg.PprofSecret = e.Secret
	}
	return cfg
}

// Start opens a session for the database and server a harness runs.
func (e Env) Start(ctx context.Context, dsn, statementsDSN, serverURL string) (*Session, error) {
	return Start(ctx, e.Config(dsn, statementsDSN, serverURL))
}
