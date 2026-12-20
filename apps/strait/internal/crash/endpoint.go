//go:build crash

package crash

import (
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"time"

	"strait/internal/publicid"
)

// KeyHeader is the request header the recorders and the endpoint ledger key
// calls on: the run ID, which every attempt of one run carries. They keep its UUID, as the database has it.
const KeyHeader = "X-Run-Id"

// IdempotencyHeader carries the key the engine gives a customer to dedupe by.
// Each Call records it.
const IdempotencyHeader = "Strait-Idempotency-Key"

// EndpointConfig sets how a fake customer endpoint behaves.
type EndpointConfig struct {
	// Dedupe makes the endpoint honor the key: the first successful call for
	// a key applies the effect and later calls replay the stored reply with
	// no new effect. When false, every successful call is an effect. A deduping
	// endpoint cannot show a repeated effect, so a test that claims a run is
	// dispatched once asserts on Report.RepeatedCallKeys instead.
	Dedupe bool
	// FailRate is the fraction of calls answered 500 before any effect, so
	// the retry path runs. 0 means never fail.
	FailRate float64
	// FailAttempts answers 500, before any effect, to every call whose attempt
	// is at or below it, so each run retries that many times before it
	// succeeds. 0 never fails.
	FailAttempts int
	// MaxLatency is the upper bound of a random delay before the endpoint
	// answers, so kills land while calls are in flight.
	MaxLatency time.Duration
}

// Endpoint is a fake customer HTTP endpoint. It runs in the test process, so
// kills of strait processes never touch its ledger. Calls records every
// request with when it arrived and when it was answered, and Hold keeps calls
// in flight so a test can make one process own a known set of runs; a held
// call of a killed process ends with Status 0. Stack.Endpoint is the default
// endpoint, and Stack.NewEndpoint makes more: the invariant check counts the
// effects of all of them.
type Endpoint struct {
	callLog
	hold

	cfg    EndpointConfig
	server *httptest.Server

	effectMu sync.Mutex
	effects  map[string]int
}

func newEndpoint(cfg EndpointConfig) *Endpoint {
	e := &Endpoint{cfg: cfg, effects: make(map[string]int)}
	e.server = httptest.NewServer(http.HandlerFunc(e.serve))
	return e
}

// URL is the address jobs dispatch to.
func (e *Endpoint) URL() string { return e.server.URL + "/run" }

// Effects returns a copy of the effect count per key.
func (e *Endpoint) Effects() map[string]int {
	e.effectMu.Lock()
	defer e.effectMu.Unlock()
	out := make(map[string]int, len(e.effects))
	maps.Copy(out, e.effects)
	return out
}

// close releases every held call and stops the server.
func (e *Endpoint) close() {
	e.Release()
	e.server.Close()
}

func (e *Endpoint) serve(w http.ResponseWriter, r *http.Request) {
	// Reading the body to its end lets the server notice a caller that goes
	// away, so a held call of a killed process ends with Status 0.
	_, _ = io.Copy(io.Discard, r.Body)
	key := publicid.UUID(r.Header.Get(KeyHeader))
	attempt, _ := strconv.Atoi(r.Header.Get("X-Attempt"))
	i := e.begin(Call{
		Key: key, IdempotencyKey: r.Header.Get(IdempotencyHeader), Attempt: attempt, At: time.Now(),
		Signed: r.Header.Get("X-Strait-Signature") != "",
	})
	gone := func() { e.update(i, func(c *Call) { c.AnsweredAt = time.Now() }) }

	if !e.hold.wait(r.Context(), attempt) {
		gone()
		return
	}
	if e.cfg.MaxLatency > 0 {
		delay := rand.N(e.cfg.MaxLatency) //nolint:gosec // test timing needs no cryptographic randomness
		if err := sleepCtx(r.Context(), delay); err != nil {
			gone()
			return
		}
	}

	var status int
	var effect bool
	e.effectMu.Lock()
	switch {
	case key == "":
		status = http.StatusBadRequest
	case e.cfg.FailRate > 0 && rand.Float64() < e.cfg.FailRate: //nolint:gosec // test fault injection needs no cryptographic randomness
		status = http.StatusInternalServerError
	case e.cfg.FailAttempts > 0 && attempt <= e.cfg.FailAttempts:
		status = http.StatusInternalServerError
	case e.cfg.Dedupe && e.effects[key] > 0:
		status = http.StatusOK
	default:
		status = http.StatusOK
		effect = true
		e.effects[key]++
	}
	e.effectMu.Unlock()
	e.update(i, func(c *Call) {
		c.Status, c.Effect, c.AnsweredAt = status, effect, time.Now()
	})

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"key":"` + key + `"}`)) //nolint:gosec // a fake endpoint answering the harness, not a browser
}
