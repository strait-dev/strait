package conformance

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/leonardomso/tick"
)

const (
	defaultStepTimeout    = 30 * time.Second
	defaultHandlerTimeout = 5 * time.Second
	defaultHeartbeatEvery = 100 * time.Millisecond
	// statePollInterval is how often the state a session leaves is read.
	statePollInterval = 100 * time.Millisecond
)

// Server is where a running Strait answers.
type Server struct {
	// GRPCAddr is the worker plane, without TLS.
	GRPCAddr string
	// BaseURL is the REST API.
	BaseURL string
	// ProjectID is the id of the project as the API shows it, with its prefix.
	ProjectID string
	// APIKey belongs to the project and may connect and read workers, write and trigger jobs, and
	// read runs.
	APIKey string
}

// Session is what a worker under test is given. A worker connects to Addr, serves Queue,
// answers every call with Handle, ends the ctx of one that cancel_task stops and sends what Handle still
// returns, opens another stream and reports its calls there once Reconnect is
// closed, asks for a drain once Drain is closed, and ends its side of the stream once Stop is closed.
type Session struct {
	Addr, APIKey             string
	WorkerID, Queue, JobSlug string
	ProtocolVersion          string
	HeartbeatEvery           time.Duration
	Handle                   func(ctx context.Context, attempt int, payload json.RawMessage) (Answer, error)
	Reconnect, Drain, Stop   <-chan struct{}
}

// Worker runs a worker for one session, for example by starting the process of an SDK. It
// returns when the worker has ended or ctx has.
type Worker func(ctx context.Context, session Session) error

// Runner runs sessions against one server.
type Runner struct {
	Server Server
	// HTTP makes the calls to the REST API. It is required: who runs the suite decides which
	// addresses its client may reach.
	HTTP *http.Client
	// StepTimeout bounds the wait for each message. The default is 30 seconds.
	StepTimeout time.Duration
	// HandlerTimeout bounds how long a handler waits for the messages that come before
	// its result. The default is 5 seconds.
	HandlerTimeout time.Duration
}

// Result is a session that kept to its script.
type Result struct {
	// Messages are the messages of the stream in order, such as "worker ack".
	Messages []string
	// Values are the values the placeholders of the script took.
	Values map[string]any
}

var errNoHTTPClient = errors.New("the runner has no HTTP client")

// Run runs one session with the worker. The error is a *DivergenceError when the session
// left its script, and says what went wrong around the session otherwise.
func (r *Runner) Run(ctx context.Context, script *Script, worker Worker) (result *Result, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	name := "conformance-" + strings.ToLower(rand.Text())
	check := newChecker(script.Steps, bindings{
		"worker_id": name, "queue": name, "job_slug": name, "protocol_version": script.Version.String(),
	})
	if r.HTTP == nil {
		return nil, errNoHTTPClient
	}
	api := restAPI{server: r.Server, client: r.HTTP, patience: r.stepTimeout()}
	jobID, err := api.createJob(ctx, name, script.Job)
	if err != nil {
		return nil, err
	}
	gateway, err := startTap(ctx, r.Server.GRPCAddr, check)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, gateway.stop(ctx)) }()

	signals, ended := signals{
		kindReconnect: make(chan struct{}), kindDrain: make(chan struct{}), kindClose: make(chan struct{}),
	}, make(chan error, 1)
	session := r.session(ctx, name, gateway.addr, script, check, signals)
	running := tick.Open(ctx, 1)
	defer func() { err = errors.Join(err, running.Close(context.WithoutCancel(ctx))) }()
	defer cancel()
	running.Go("conformance worker", func(ctx context.Context) (tick.None, error) {
		ended <- worker(ctx, session)
		return tick.None{}, nil
	})

	runID, err := r.play(ctx, script, check, api, jobID, signals)
	if err != nil {
		return nil, err
	}
	if err := awaitWorker(ctx, ended, r.stepTimeout()); err != nil {
		return nil, err
	}
	err = errors.Join(
		r.checkState(ctx, api, check, "/v2/runs/"+runID, "run", script.Run),
		r.checkState(ctx, api, check, "/v2/workers/"+session.WorkerID, "worker", script.Worker),
		// A message that came after the last step is a divergence too.
		check.wait(ctx, len(script.Steps), r.stepTimeout()),
	)
	if err != nil {
		return nil, err
	}
	return &Result{Messages: check.messages(), Values: check.bound()}, nil
}

func (r *Runner) session(ctx context.Context, name, addr string, script *Script, check *checker, signals signals) Session {
	return Session{
		Addr: addr, APIKey: r.Server.APIKey,
		WorkerID: name, Queue: name, JobSlug: name,
		ProtocolVersion: script.Version.String(),
		HeartbeatEvery:  defaultHeartbeatEvery,
		Handle:          r.handler(ctx, script, check),
		Reconnect:       signals[kindReconnect],
		Drain:           signals[kindDrain],
		Stop:            signals[kindClose],
	}
}

// signals are what the runner closes to have the worker do something it does not do by itself, under the
// kind of the step.
type signals map[string]chan struct{}

// play does the runner's part of the script: it triggers the run once the worker is connected, and has
// the worker reconnect, drain and close when that is the next step.
func (r *Runner) play(
	ctx context.Context, script *Script, check *checker, api restAPI, jobID string, signals signals,
) (runID string, err error) {
	if err := check.wait(ctx, script.next(0, SideServer, "task_assignment"), r.stepTimeout()); err != nil {
		return "", err
	}
	if runID, err = api.trigger(ctx, jobID, script.Answers); err != nil {
		return "", err
	}
	for at, step := range script.Steps {
		signal, ok := signals[step.Kind]
		if !ok || step.From != SideWorker {
			continue
		}
		if err := check.wait(ctx, at, r.stepTimeout()); err != nil {
			return "", err
		}
		close(signal)
	}
	return runID, check.wait(ctx, len(script.Steps), r.stepTimeout())
}

func (r *Runner) stepTimeout() time.Duration { return cmp.Or(r.StepTimeout, defaultStepTimeout) }

// handler returns the handler of the session's job. It answers from the payload once the
// script wants the result, so the session is the same however fast the machine is.
//
// It stands for customer code that does not stop the moment it is told to: it holds the answer of a call
// that cancel_task stopped until the script wants it. The call's ctx has to have ended by then.
func (r *Runner) handler(session context.Context, script *Script, check *checker) func(context.Context, int, json.RawMessage) (Answer, error) {
	timeout := cmp.Or(r.HandlerTimeout, defaultHandlerTimeout)
	return func(ctx context.Context, attempt int, payload json.RawMessage) (Answer, error) {
		var given struct {
			Answers []Answer `json:"answers"`
		}
		if err := json.Unmarshal(payload, &given); err != nil {
			return Answer{}, fmt.Errorf("decode payload: %w", err)
		}
		if attempt < 1 || attempt > len(given.Answers) {
			return Answer{}, fmt.Errorf("the session has no answer for attempt %d", attempt)
		}
		// The result of attempt n is the nth of the script. The wait ends early when the
		// script waits for a message the worker does not send: its result then shows which.
		step := -1
		for range attempt {
			step = script.next(step+1, SideWorker, "task_result")
			if step < 0 {
				return given.Answers[attempt-1], nil
			}
		}
		check.reached(session, step, timeout)
		if script.canceled(attempt, step) && !stopped(ctx, timeout) {
			return Answer{Error: "cancel_task did not reach the handler"}, nil
		}
		return given.Answers[attempt-1], nil
	}
}

func stopped(ctx context.Context, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return true
	case <-timer.C:
		return false
	}
}

var errWorkerStillRuns = errors.New("the worker did not return after its stream ended")

func awaitWorker(ctx context.Context, ended <-chan error, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-ended:
		if err != nil {
			return fmt.Errorf("the worker: %w", err)
		}
		return nil
	case <-timer.C:
		return errWorkerStillRuns
	case <-ctx.Done():
		return ctx.Err()
	}
}

// checkState reads a resource until it holds what the session leaves behind.
func (r *Runner) checkState(ctx context.Context, api restAPI, check *checker, path, name string, want map[string]any) error {
	ctx, cancel := context.WithTimeout(ctx, r.stepTimeout())
	defer cancel()
	var differs error
	for {
		var got map[string]any
		if err := api.get(ctx, path, &got); err != nil {
			return errors.Join(err, differs)
		}
		if differs = check.bound().match(name, want, got, false); differs == nil {
			return nil
		}
		if err := pause(ctx, statePollInterval); err != nil {
			return fmt.Errorf("the state after the session: %w", differs)
		}
	}
}

func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
