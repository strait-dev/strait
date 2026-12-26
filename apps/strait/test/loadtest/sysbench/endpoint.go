package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"strait/internal/dispatch"
	"strait/internal/publicid"
)

// call is what the endpoint saw of one run: when its first request arrived,
// when the answer was sent, the tag in the URL path, and the request body.
type call struct {
	Arrived  time.Time
	Answered time.Time
	Tag      string
	Body     string
}

// endpoint is the customer's HTTP endpoint. A request to /delay/<ms>/<tag>
// answers 200 after <ms> milliseconds. It records the first request of each
// run, keyed by the X-Run-ID header, and counts repeats.
type endpoint struct {
	URL string

	srv        *http.Server
	mu         sync.Mutex
	calls      map[string]*call
	order      []string
	keepBodies bool
	duplicates atomic.Int64
	total      atomic.Int64
	inflight   atomic.Int64
	peak       atomic.Int64

	// callbacks, when set, makes the calls of the runs whose job carries callbackTag before
	// their call is answered, and onArrival is told of every run.
	callbacks atomic.Pointer[runCallbacks]
	onArrival atomic.Pointer[func(runID string)]
}

// callbackTag marks the endpoint of a job whose runs call the API back.
const callbackTag = "calls"

func startEndpoint(keepBodies bool) (*endpoint, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", net.JoinHostPort(serverMachine.Self, "0"))
	if err != nil {
		return nil, fmt.Errorf("listen for the endpoint: %w", err)
	}
	e := &endpoint{
		URL:        "http://" + listener.Addr().String(),
		calls:      make(map[string]*call, 1<<16),
		keepBodies: keepBodies,
	}
	e.srv = &http.Server{Handler: e, ReadHeaderTimeout: 10 * time.Second}
	serve("the customer endpoint", e.srv, listener)
	return e, nil
}

// ServeHTTP records the call and answers after the delay in the path.
func (e *endpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	arrived := time.Now()
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	e.total.Add(1)
	now := e.inflight.Add(1)
	defer e.inflight.Add(-1)
	for {
		peak := e.peak.Load()
		if now <= peak || e.peak.CompareAndSwap(peak, now) {
			break
		}
	}

	delay, tag := parsePath(r.URL.Path)
	runID := publicid.UUID(r.Header.Get("X-Run-Id"))
	var seen *call
	if runID != "" {
		e.mu.Lock()
		if _, dup := e.calls[runID]; dup {
			e.duplicates.Add(1)
		} else {
			seen = &call{Arrived: arrived, Tag: tag}
			if e.keepBodies {
				seen.Body = string(body)
			}
			e.calls[runID] = seen
			e.order = append(e.order, runID)
		}
		e.mu.Unlock()
	}
	if told := e.onArrival.Load(); told != nil && runID != "" {
		(*told)(runID)
	}
	if callbacks := e.callbacks.Load(); callbacks != nil && tag == callbackTag {
		callbacks.run(r.Context(), runID, r.Header.Get(dispatch.HeaderRunToken))
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	if seen != nil {
		answered := time.Now()
		e.mu.Lock()
		seen.Answered = answered
		e.mu.Unlock()
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func (e *endpoint) close(ctx context.Context) {
	_ = e.srv.Shutdown(ctx)
}

// parsePath reads /delay/<ms>/<tag>.
func parsePath(path string) (wait time.Duration, label string) {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) < 2 || parts[0] != "delay" {
		return 0, ""
	}
	ms, err := strconv.Atoi(parts[1])
	if err != nil || ms < 0 {
		return 0, ""
	}
	tag := ""
	if len(parts) > 2 {
		tag = strings.Join(parts[2:], "/")
	}
	return time.Duration(ms) * time.Millisecond, tag
}

// url is the job endpoint URL that answers after delay and tags its calls.
func (e *endpoint) url(delay time.Duration, tag string) string {
	return fmt.Sprintf("%s/delay/%d/%s", e.URL, delay.Milliseconds(), tag)
}

// arrival returns the first call of the run.
func (e *endpoint) arrival(runID string) (call, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	seen, ok := e.calls[runID]
	if !ok {
		return call{}, false
	}
	return *seen, true
}

// arrived counts how many of the runs have called the endpoint.
func (e *endpoint) arrived(runIDs []string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, id := range runIDs {
		if _, ok := e.calls[id]; ok {
			n++
		}
	}
	return n
}

// snapshot copies every recorded call.
func (e *endpoint) snapshot() map[string]call {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[string]call, len(e.calls))
	for id, c := range e.calls {
		out[id] = *c
	}
	return out
}
