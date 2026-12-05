//go:build crash

package crash

import (
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"time"
)

// KeyHeader is the request header the endpoint reads the idempotency key
// from. Today's engine sends no separate key header: the run ID is the key
// that every attempt of one run carries.
const KeyHeader = "X-Run-ID"

// EndpointConfig sets how the fake customer endpoint behaves.
type EndpointConfig struct {
	// Dedupe makes the endpoint honor the key: the first successful call for
	// a key applies the effect and later calls replay the stored reply with
	// no new effect. When false, every successful call is an effect.
	Dedupe bool
	// FailRate is the fraction of calls answered 500 before any effect, so
	// the retry path runs. 0 means never fail.
	FailRate float64
	// MaxLatency is the upper bound of a random delay before the endpoint
	// answers, so kills land while calls are in flight.
	MaxLatency time.Duration
}

// Call is one request the endpoint received.
type Call struct {
	Key     string
	Attempt int
	Status  int
	// Effect is true when this call applied the side effect.
	Effect bool
	At     time.Time
}

// Endpoint is a fake customer HTTP endpoint. It runs in the test process, so
// kills of strait processes never touch its ledger.
type Endpoint struct {
	cfg    EndpointConfig
	server *httptest.Server

	mu      sync.Mutex
	calls   []Call
	effects map[string]int
}

func newEndpoint(cfg EndpointConfig) *Endpoint {
	e := &Endpoint{cfg: cfg, effects: make(map[string]int)}
	e.server = httptest.NewServer(http.HandlerFunc(e.serve))
	return e
}

// URL is the address jobs dispatch to.
func (e *Endpoint) URL() string { return e.server.URL + "/run" }

// Calls returns a copy of every call received so far, in arrival order.
func (e *Endpoint) Calls() []Call {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Call, len(e.calls))
	copy(out, e.calls)
	return out
}

// Effects returns a copy of the effect count per key.
func (e *Endpoint) Effects() map[string]int {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[string]int, len(e.effects))
	for k, v := range e.effects {
		out[k] = v
	}
	return out
}

func (e *Endpoint) close() { e.server.Close() }

func (e *Endpoint) serve(w http.ResponseWriter, r *http.Request) {
	if e.cfg.MaxLatency > 0 {
		delay := rand.N(e.cfg.MaxLatency) //nolint:gosec // test timing needs no cryptographic randomness
		select {
		case <-r.Context().Done():
			return
		case <-time.After(delay):
		}
	}
	key := r.Header.Get(KeyHeader)
	attempt, _ := strconv.Atoi(r.Header.Get("X-Attempt"))
	call := Call{Key: key, Attempt: attempt, At: time.Now()}

	e.mu.Lock()
	switch {
	case key == "":
		call.Status = http.StatusBadRequest
	case e.cfg.FailRate > 0 && rand.Float64() < e.cfg.FailRate: //nolint:gosec // test fault injection needs no cryptographic randomness
		call.Status = http.StatusInternalServerError
	case e.cfg.Dedupe && e.effects[key] > 0:
		call.Status = http.StatusOK
	default:
		call.Status = http.StatusOK
		call.Effect = true
		e.effects[key]++
	}
	e.calls = append(e.calls, call)
	e.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(call.Status)
	_, _ = w.Write([]byte(`{"key":"` + key + `"}`))
}
