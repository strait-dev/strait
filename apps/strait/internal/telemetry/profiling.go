package telemetry

import (
	"fmt"
	"runtime"

	"github.com/grafana/pyroscope-go"
)

const (
	DefaultMutexProfileFraction = 100
	DefaultBlockProfileRate     = 100000
)

// ProfilingConfig holds settings for continuous profiling via Pyroscope.
type ProfilingConfig struct {
	Endpoint    string
	AuthToken   string
	ServiceName string
	Environment string
}

// InitProfiling starts continuous profiling with Pyroscope. If Endpoint is empty,
// profiling is disabled and a no-op shutdown function is returned.
func InitProfiling(cfg ProfilingConfig) (shutdown func(), err error) {
	if cfg.Endpoint == "" {
		return func() {}, nil
	}

	EnableRuntimeProfiling(DefaultMutexProfileFraction, DefaultBlockProfileRate)

	profiler, err := pyroscope.Start(pyroscopeConfig(cfg))
	if err != nil {
		return nil, fmt.Errorf("start pyroscope profiler: %w", err)
	}

	return func() {
		_ = profiler.Stop()
	}, nil
}

// pyroscopeConfig maps the profiling settings onto the Pyroscope client. The
// client's AuthToken field is deprecated and the client logs a warning on every
// upload that uses it, so the token travels as the bearer Authorization header
// the client documents for a custom setup. PYROSCOPE_AUTH_TOKEN keeps its
// meaning: the same bearer token reaches the server.
func pyroscopeConfig(cfg ProfilingConfig) pyroscope.Config {
	var headers map[string]string
	if cfg.AuthToken != "" {
		headers = map[string]string{"Authorization": "Bearer " + cfg.AuthToken}
	}
	return pyroscope.Config{
		ApplicationName: cfg.ServiceName,
		ServerAddress:   cfg.Endpoint,
		HTTPHeaders:     headers,
		Tags:            map[string]string{"environment": cfg.Environment},
		ProfileTypes: []pyroscope.ProfileType{
			pyroscope.ProfileCPU,
			pyroscope.ProfileGoroutines,
			pyroscope.ProfileAllocObjects,
			pyroscope.ProfileAllocSpace,
			pyroscope.ProfileInuseObjects,
			pyroscope.ProfileInuseSpace,
			pyroscope.ProfileMutexCount,
			pyroscope.ProfileMutexDuration,
			pyroscope.ProfileBlockCount,
			pyroscope.ProfileBlockDuration,
		},
	}
}

// EnableRuntimeProfiling configures process-wide mutex and block profiling
// rates for pprof consumers. Passing 0 disables the corresponding profile.
func EnableRuntimeProfiling(mutexFraction, blockRate int) {
	// Use moderate sampling rates to limit production overhead (~0.5% CPU).
	// Rate of 5 would record nearly every event; 100000 samples ~1 in 100k ns events.
	runtime.SetMutexProfileFraction(mutexFraction)
	runtime.SetBlockProfileRate(blockRate)
}
