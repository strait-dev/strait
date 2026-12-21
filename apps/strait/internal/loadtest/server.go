//go:build loadtest

package loadtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"

	"strait/internal/publicid"
)

// TestServer provides HTTP endpoints that simulate real job targets.
// It runs on localhost during load tests and serves as the endpoint_url
// for HTTP-mode jobs.
type TestServer struct {
	srv          *http.Server
	addr         string
	hmacSecret   string
	unsigned     bool
	maxBodyBytes int64
	stats        ServerStats
	started      time.Time
	serving      *tick.Scope // nil before Start

	// ledger counts deliveries per run ID while a chaos scenario runs. It is
	// nil outside a scenario so long endurance runs do not grow a map without
	// bound.
	ledger atomic.Pointer[dispatchLedger]
}

// dispatchLedger counts how many times each run was delivered to the endpoint.
type dispatchLedger struct {
	mu     sync.Mutex
	counts map[string]int64
}

type TestServerOption func(*TestServer)

// WithTestServerHMACSecret requires signed POST dispatches using the same
// Strait HMAC headers used by production HTTP-mode jobs.
func WithTestServerHMACSecret(secret string) TestServerOption {
	return func(ts *TestServer) {
		ts.hmacSecret = secret
	}
}

// WithUnsignedDispatch explicitly disables dispatch signature verification.
func WithUnsignedDispatch() TestServerOption {
	return func(ts *TestServer) {
		ts.unsigned = true
	}
}

// ServerStats tracks request counts across all endpoints.
type ServerStats struct {
	FastEcho      atomic.Int64
	SlowProcess   atomic.Int64
	VariableLoad  atomic.Int64
	Flaky         atomic.Int64
	ErrorScenario atomic.Int64
	MemoryHeavy   atomic.Int64
	CostReporter  atomic.Int64
	Total         atomic.Int64
}

// ServerStatsSnapshot is a point-in-time snapshot of server stats.
type ServerStatsSnapshot struct {
	FastEcho      int64 `json:"fast_echo"`
	SlowProcess   int64 `json:"slow_process"`
	VariableLoad  int64 `json:"variable_load"`
	Flaky         int64 `json:"flaky"`
	ErrorScenario int64 `json:"error_scenario"`
	MemoryHeavy   int64 `json:"memory_heavy"`
	CostReporter  int64 `json:"cost_reporter"`
	Total         int64 `json:"total"`
}

// NewTestServer creates a test HTTP server on localhost for the given port.
func NewTestServer(port int, opts ...TestServerOption) *TestServer {
	ts := &TestServer{
		addr:         fmt.Sprintf("127.0.0.1:%d", port),
		maxBodyBytes: 1 << 20,
		started:      time.Now(),
	}
	for _, opt := range opts {
		opt(ts)
	}

	mux := http.NewServeMux()
	mux.Handle("POST /fast-echo", ts.requireDispatchSignature(http.HandlerFunc(ts.handleFastEcho)))
	mux.Handle("POST /slow-process", ts.requireDispatchSignature(http.HandlerFunc(ts.handleSlowProcess)))
	mux.Handle("POST /variable-load", ts.requireDispatchSignature(http.HandlerFunc(ts.handleVariableLoad)))
	mux.Handle("POST /flaky", ts.requireDispatchSignature(http.HandlerFunc(ts.handleFlaky)))
	mux.Handle("POST /error-scenario", ts.requireDispatchSignature(http.HandlerFunc(ts.handleErrorScenario)))
	mux.Handle("POST /memory-heavy", ts.requireDispatchSignature(http.HandlerFunc(ts.handleMemoryHeavy)))
	mux.Handle("POST /cost-reporter", ts.requireDispatchSignature(http.HandlerFunc(ts.handleCostReporter)))
	mux.HandleFunc("GET /health", ts.handleHealth)
	mux.HandleFunc("GET /stats", ts.handleStats)

	ts.srv = &http.Server{
		Addr:              ts.addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	return ts
}

// Start begins serving requests in a background goroutine.
// If the configured port is in use, it falls back to an OS-assigned port.
func (ts *TestServer) Start() error {
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", ts.addr)
	if err != nil {
		// Port in use - try OS-assigned port
		ln, err = lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			return fmt.Errorf("test server failed to listen: %w", err)
		}
	}

	// Extract actual port
	actualAddr := ln.Addr().String()
	ts.addr = actualAddr

	ts.serving = tick.Open(context.Background(), 1)
	ts.serving.Go("test server", func(context.Context) (tick.None, error) {
		if err := ts.srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			return tick.None{}, fmt.Errorf("test server stopped: %w", err)
		}
		return tick.None{}, nil
	})

	return nil
}

// Close shuts down the test server. It also returns the error of a server that stopped
// before, because the runs it did not answer look like failures of Strait.
func (ts *TestServer) Close() error {
	err := ts.srv.Close()
	if ts.serving == nil {
		return err
	}
	return errors.Join(err, ts.serving.Close(context.Background()))
}

// Addr returns the server listen address.
func (ts *TestServer) Addr() string {
	return ts.addr
}

// URL returns the full URL for the given endpoint path.
func (ts *TestServer) URL(path string) string {
	return fmt.Sprintf("http://%s%s", ts.addr, path)
}

// StartDispatchLedger begins counting deliveries per run ID, dropping any
// earlier counts. Deliveries are keyed by the X-Run-ID header Strait sets on
// every HTTP dispatch.
func (ts *TestServer) StartDispatchLedger() {
	ts.ledger.Store(&dispatchLedger{counts: make(map[string]int64)})
}

// StopDispatchLedger stops counting deliveries and drops the counts.
func (ts *TestServer) StopDispatchLedger() {
	ts.ledger.Store(nil)
}

// DispatchCount reports how many times the run was delivered while the ledger
// was running. A count above one means the engine delivered the run again.
func (ts *TestServer) DispatchCount(runID string) int64 {
	l := ts.ledger.Load()
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.counts[runID]
}

// Snapshot returns a point-in-time copy of server stats.
func (ts *TestServer) Snapshot() ServerStatsSnapshot {
	return ServerStatsSnapshot{
		FastEcho:      ts.stats.FastEcho.Load(),
		SlowProcess:   ts.stats.SlowProcess.Load(),
		VariableLoad:  ts.stats.VariableLoad.Load(),
		Flaky:         ts.stats.Flaky.Load(),
		ErrorScenario: ts.stats.ErrorScenario.Load(),
		MemoryHeavy:   ts.stats.MemoryHeavy.Load(),
		CostReporter:  ts.stats.CostReporter.Load(),
		Total:         ts.stats.Total.Load(),
	}
}

func (ts *TestServer) recordDispatch(r *http.Request) {
	l := ts.ledger.Load()
	if l == nil {
		return
	}
	runID := publicid.UUID(r.Header.Get("X-Run-Id"))
	if runID == "" {
		return
	}
	l.mu.Lock()
	l.counts[runID]++
	l.mu.Unlock()
}

func (ts *TestServer) requireDispatchSignature(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ts.hmacSecret == "" {
			if ts.unsigned {
				ts.recordDispatch(r)
				next.ServeHTTP(w, r)
				return
			}
			http.Error(w, "dispatch signature verification not configured", http.StatusInternalServerError)
			return
		}
		if ts.unsigned {
			ts.recordDispatch(r)
			next.ServeHTTP(w, r)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, ts.maxBodyBytes))
		if err != nil {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		if err := VerifyStraitDispatchSignature(ts.hmacSecret, body, r); err != nil {
			http.Error(w, "invalid dispatch signature", http.StatusUnauthorized)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		ts.recordDispatch(r)
		next.ServeHTTP(w, r)
	})
}

// handleFastEcho responds immediately with the received payload.
// Simulates fast HTTP-dispatch jobs.
func (ts *TestServer) handleFastEcho(w http.ResponseWriter, r *http.Request) {
	ts.stats.FastEcho.Add(1)
	ts.stats.Total.Add(1)

	var body json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"echo":      body,
		"timestamp": time.Now().UnixMilli(),
	})
}

// handleSlowProcess simulates work taking 1-5 seconds.
func (ts *TestServer) handleSlowProcess(w http.ResponseWriter, _ *http.Request) {
	ts.stats.SlowProcess.Add(1)
	ts.stats.Total.Add(1)

	delay := time.Duration(1+rand.IntN(4)) * time.Second
	time.Sleep(delay)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"processed": true,
		"delay_ms":  delay.Milliseconds(),
		"timestamp": time.Now().UnixMilli(),
	})
}

// handleVariableLoad generates configurable CPU load.
func (ts *TestServer) handleVariableLoad(w http.ResponseWriter, _ *http.Request) {
	ts.stats.VariableLoad.Add(1)
	ts.stats.Total.Add(1)

	// Simulate variable processing time (100ms-2s)
	delay := time.Duration(100+rand.IntN(1900)) * time.Millisecond
	start := time.Now()

	// Do some actual work during the delay
	iterations := 0
	for time.Since(start) < delay {
		// Busy-wait with real computation
		_ = rand.IntN(1000) * rand.IntN(1000)
		iterations++
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"iterations": iterations,
		"delay_ms":   time.Since(start).Milliseconds(),
	})
}

// handleFlaky fails ~20% of the time to test retry behavior.
func (ts *TestServer) handleFlaky(w http.ResponseWriter, _ *http.Request) {
	ts.stats.Flaky.Add(1)
	ts.stats.Total.Add(1)

	if rand.IntN(5) == 0 {
		http.Error(w, "simulated failure", http.StatusInternalServerError)
		return
	}

	time.Sleep(time.Duration(50+rand.IntN(200)) * time.Millisecond)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success":   true,
		"timestamp": time.Now().UnixMilli(),
	})
}

func (ts *TestServer) handleErrorScenario(w http.ResponseWriter, r *http.Request) {
	ts.stats.ErrorScenario.Add(1)
	ts.stats.Total.Add(1)

	// Strait sends the run's payload as the body. The scenario may also sit under "payload", as
	// a caller that wraps it sends it.
	var body struct {
		Scenario string `json:"scenario"`
		Payload  struct {
			Scenario string `json:"scenario"`
		} `json:"payload"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if body.Scenario == "" {
		body.Scenario = body.Payload.Scenario
	}
	switch ErrorScenarioAnswer(body.Scenario) {
	case ErrorAnswerSuccess:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
	case ErrorAnswerHang:
		// The job's attempt timeout ends the call.
		<-r.Context().Done()
	case ErrorAnswerDrop:
		// A process that dies mid-call: the connection closes with no answer.
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		panic(http.ErrAbortHandler)
	default:
		http.Error(w, "simulated "+body.Scenario, http.StatusInternalServerError)
	}
}

// ErrorAnswer is how the error scenario endpoint answers a scenario.
type ErrorAnswer string

const (
	// ErrorAnswerSuccess answers 200.
	ErrorAnswerSuccess ErrorAnswer = "success"
	// ErrorAnswerFail answers 500.
	ErrorAnswerFail ErrorAnswer = "fail"
	// ErrorAnswerHang never answers.
	ErrorAnswerHang ErrorAnswer = "hang"
	// ErrorAnswerDrop closes the connection without an answer.
	ErrorAnswerDrop ErrorAnswer = "drop"
)

// ErrorScenarioTimeoutSecs is the attempt timeout of the error scenario job, which ends the
// scenarios that hang.
const ErrorScenarioTimeoutSecs = 5

// ErrorScenarioAnswer is how the endpoint answers each of the 12 error scenarios. An HTTP job
// sees only the answer, so a crash, a kill and an error of the code all reach Strait as a failed
// call.
func ErrorScenarioAnswer(scenario string) ErrorAnswer {
	switch scenario {
	case "clean_exit":
		return ErrorAnswerSuccess
	case "infinite_loop", "sdk_timeout":
		return ErrorAnswerHang
	case "segfault", "exit_code_137":
		return ErrorAnswerDrop
	default:
		return ErrorAnswerFail
	}
}

// handleMemoryHeavy allocates memory to simulate heavy responses.
func (ts *TestServer) handleMemoryHeavy(w http.ResponseWriter, _ *http.Request) {
	ts.stats.MemoryHeavy.Add(1)
	ts.stats.Total.Add(1)

	// Generate a large-ish response (~100KB)
	items := make([]map[string]any, 1000)
	for i := range items {
		items[i] = map[string]any{
			"id":    i,
			"value": fmt.Sprintf("item-%d-data-padding-for-size", i),
			"score": rand.Float64() * 100,
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"items": items,
		"count": len(items),
	})
}

// handleCostReporter simulates a job that reports external service cost metadata.
func (ts *TestServer) handleCostReporter(w http.ResponseWriter, _ *http.Request) {
	ts.stats.CostReporter.Add(1)
	ts.stats.Total.Add(1)

	time.Sleep(time.Duration(200+rand.IntN(300)) * time.Millisecond)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"cost": map[string]any{
			"provider":       "external_api",
			"operation":      "document_parse",
			"units":          800 + rand.IntN(500),
			"total_cost_usd": 0.01 + rand.Float64()*0.05,
		},
		"result": "processed",
	})
}

func (ts *TestServer) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": "ok",
		"uptime": time.Since(ts.started).String(),
	})
}

func (ts *TestServer) handleStats(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(ts.Snapshot())
}
