//go:build integration

package journey

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil/stack"
)

// poll is how often a journey reads the API while it waits for a state.
const poll = 100 * time.Millisecond

// journey is one real strait binary in all mode, on a database of its own, with
// the project every request names. A journey talks to it only as a customer
// does: over the REST API, and through customer endpoints the test serves. It
// reads the database only to set what a clock would move, such as a schedule's
// next fire.
type journey struct {
	*stack.Stack

	t *testing.T
}

// start brings up the binary in all mode with env added to the stack's
// environment, and the stack's project.
func start(t *testing.T, env map[string]string) *journey {
	t.Helper()
	s := stack.Start(t, stack.Config{
		Name:      "journey",
		Processes: []stack.ProcessSpec{{Name: "all", Mode: stack.ModeAll}},
		Env:       env,
		Transport: publicidtest.Transport{},
	})
	project := &domain.Project{ID: s.ProjectID(), OrgID: "org-" + s.ProjectID(), Name: s.ProjectID()}
	require.NoError(t, store.New(s.DB).CreateProject(t.Context(), project), "create the project of the stack")
	return &journey{Stack: s, t: t}
}

// on returns the journey for a subtest, so a failed check stops the subtest
// and not its parent.
func (j *journey) on(t *testing.T) *journey {
	t.Helper()
	return &journey{Stack: j.Stack, t: t}
}

// ctx is the context of the journey's test, which ends with it.
func (j *journey) ctx() context.Context {
	return j.t.Context()
}

// call sends one request as the stack's internal client and returns the answer.
func (j *journey) call(method, path string, body any) stack.Response {
	j.t.Helper()
	return j.callWith(nil, method, path, body)
}

// callWith is call with headers of the caller's own, such as an API key.
func (j *journey) callWith(header http.Header, method, path string, body any) stack.Response {
	j.t.Helper()
	resp, err := j.Request(j.ctx(), method, path, header, body)
	require.NoError(j.t, err, "%s %s", method, path)
	return resp
}

// must sends a request, requires the status, and decodes the body into out
// when out is not nil.
func (j *journey) must(method, path string, body any, want int, out any) stack.Response {
	j.t.Helper()
	resp := j.call(method, path, body)
	require.Equal(j.t, want, resp.Status, "%s %s: %s", method, path, resp.Body)
	if out != nil {
		require.NoError(j.t, resp.Decode(out))
	}
	return resp
}

// name returns a slug no other journey of the stack uses.
func name(prefix string) string {
	return prefix + "-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
}

// createJob creates an HTTP job that calls url and returns its id. fields are
// sent over the defaults: 30 s per call and 3 attempts.
func (j *journey) createJob(slug, url string, fields map[string]any) string {
	j.t.Helper()
	body := map[string]any{
		"project_id": j.ProjectID(), "name": slug, "slug": slug, "endpoint_url": url,
		"timeout_secs": 30, "max_attempts": 3,
	}
	maps.Copy(body, fields)
	var out struct {
		ID string `json:"id"`
	}
	j.must(http.MethodPost, "/v2/jobs", body, http.StatusCreated, &out)
	require.NotEmpty(j.t, out.ID)
	return out.ID
}

// trigger triggers one run of a job with body and returns its id.
func (j *journey) trigger(jobID string, body map[string]any) string {
	j.t.Helper()
	if body == nil {
		body = map[string]any{}
	}
	var out struct {
		ID string `json:"id"`
	}
	j.must(http.MethodPost, "/v2/jobs/"+jobID+"/trigger", body, http.StatusCreated, &out)
	require.NotEmpty(j.t, out.ID)
	return out.ID
}

// run is a run as GET /v2/runs/{run_id} answers it.
type run struct {
	ID            string          `json:"id"`
	Kind          string          `json:"kind"`
	Status        string          `json:"status"`
	Attempt       int             `json:"attempt"`
	MaxAttempts   int             `json:"max_attempts"`
	Error         string          `json:"error"`
	FailureReason string          `json:"failure_reason"`
	Result        json.RawMessage `json:"result"`
	Payload       json.RawMessage `json:"payload"`
	ParentRunID   *string         `json:"parent_run_id"`
	ScheduleID    *string         `json:"schedule_id"`
	CreatedAt     time.Time       `json:"created_at"`
	ScheduledAt   *time.Time      `json:"scheduled_at"`
	StartedAt     *time.Time      `json:"started_at"`
	FinishedAt    *time.Time      `json:"finished_at"`
	ExpiresAt     *time.Time      `json:"expires_at"`
	Target        struct {
		ID      string `json:"id"`
		Kind    string `json:"kind"`
		Version int    `json:"version"`
	} `json:"target"`
}

// terminal reports whether a run has ended.
func (r run) terminal() bool {
	switch domain.RunStateName(r.Status) {
	case domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateTimedOut, domain.RunStateExpired,
		domain.RunStateCanceled, domain.RunStateDeadLetter:
		return true
	default:
		return false
	}
}

// getRun reads one run.
func (j *journey) getRun(id string) run {
	j.t.Helper()
	var r run
	j.must(http.MethodGet, "/v2/runs/"+id, nil, http.StatusOK, &r)
	return r
}

// waitRun reads a run until done holds, and fails the journey with the last
// read when within passes first.
func (j *journey) waitRun(id string, within time.Duration, what string, done func(run) bool) run {
	j.t.Helper()
	var last run
	j.eventually(within, fmt.Sprintf("run %s %s", id, what), func() bool {
		last = j.getRun(id)
		return done(last)
	}, func() string {
		return fmt.Sprintf("last read: status %s attempt %d error %q", last.Status, last.Attempt, last.Error)
	})
	return last
}

// waitEnded waits until a run has ended.
func (j *journey) waitEnded(id string, within time.Duration) run {
	j.t.Helper()
	return j.waitRun(id, within, "ends", run.terminal)
}

// eventually polls cond until it holds, and fails the journey after within with
// what and the detail.
func (j *journey) eventually(within time.Duration, what string, cond func() bool, detail func() string) {
	j.t.Helper()
	deadline := time.Now().Add(within)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			msg := ""
			if detail != nil {
				msg = detail()
			}
			require.FailNow(j.t, "journey: timed out waiting for "+what, msg)
		}
		select {
		case <-j.ctx().Done():
			require.FailNow(j.t, "journey: context ended waiting for "+what)
		case <-time.After(poll):
		}
	}
}

// page reads every item of a list route.
func (j *journey) page(path string) []json.RawMessage {
	j.t.Helper()
	var all []json.RawMessage
	cursor := ""
	for {
		p := path
		sep := "?"
		if strings.Contains(p, "?") {
			sep = "&"
		}
		p += sep + "limit=100"
		if cursor != "" {
			p += "&cursor=" + cursor
		}
		var out struct {
			Data       []json.RawMessage `json:"data"`
			HasMore    bool              `json:"has_more"`
			NextCursor string            `json:"next_cursor"`
		}
		j.must(http.MethodGet, p, nil, http.StatusOK, &out)
		all = append(all, out.Data...)
		if !out.HasMore || out.NextCursor == "" {
			return all
		}
		cursor = out.NextCursor
	}
}

// customerCall is one request a customer endpoint received.
type customerCall struct {
	// RunID is the run the call is for, as the database has it.
	RunID   string
	Attempt int
	Header  http.Header
	Body    []byte
	At      time.Time
	// Done is when the endpoint answered, or saw the caller go away.
	Done time.Time
	// Gone is true when the caller went away before the answer.
	Gone bool
	// Status is the answer, 0 when the caller went away first.
	Status int
}

// customer is an HTTP endpoint of a customer that a test controls: answer
// decides each reply, and the endpoint records every call and how many were in
// flight at once.
type customer struct {
	srv    *httptest.Server
	answer func(w http.ResponseWriter, r *http.Request, c customerCall) int

	mu          sync.Mutex
	calls       []customerCall
	inFlight    int
	maxInFlight int
}

// reply answers a call with status and a JSON body.
func reply(w http.ResponseWriter, status int, body string) int {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
	return status
}

// answerOK answers every call 200 with an empty object.
func answerOK(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
	return reply(w, http.StatusOK, `{}`)
}

// newCustomer starts an endpoint that closes with the stack. answer writes the
// reply and returns its status, or 0 when the caller went away first.
func (j *journey) newCustomer(answer func(w http.ResponseWriter, r *http.Request, c customerCall) int) *customer {
	c := &customer{answer: answer}
	c.srv = httptest.NewServer(http.HandlerFunc(c.serve))
	j.AddCloser(c.srv.Close)
	return c
}

// URL is the address a job calls.
func (c *customer) URL() string { return c.srv.URL + "/run" }

// Calls returns a copy of every call so far, in arrival order.
func (c *customer) Calls() []customerCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]customerCall, len(c.calls))
	copy(out, c.calls)
	return out
}

// CallsFor returns the calls of one run, in arrival order.
func (c *customer) CallsFor(runID string) []customerCall {
	var out []customerCall
	for _, call := range c.Calls() {
		if call.RunID == runID {
			out = append(out, call)
		}
	}
	return out
}

// MaxInFlight is the most calls the endpoint held at once.
func (c *customer) MaxInFlight() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxInFlight
}

func (c *customer) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	attempt, _ := strconv.Atoi(r.Header.Get("X-Attempt"))
	call := customerCall{
		RunID: publicid.UUID(r.Header.Get(stack.KeyHeader)), Attempt: attempt, Header: r.Header.Clone(), Body: body,
		At: time.Now(),
	}
	c.mu.Lock()
	i := len(c.calls)
	c.calls = append(c.calls, call)
	c.inFlight++
	c.maxInFlight = max(c.maxInFlight, c.inFlight)
	c.mu.Unlock()

	status := c.answer(w, r, call)

	c.mu.Lock()
	c.inFlight--
	c.calls[i].Done = time.Now()
	c.calls[i].Status = status
	c.calls[i].Gone = status == 0
	c.mu.Unlock()
}

// apiURL is the address of the API, for a customer endpoint that calls back.
func (j *journey) apiURL() string {
	p := j.APIProcess()
	require.NotNil(j.t, p, "no api process")
	return p.BaseURL()
}

// bearer is the header of a request made with a token.
func bearer(token string) http.Header {
	return http.Header{"Authorization": {"Bearer " + token}}
}
