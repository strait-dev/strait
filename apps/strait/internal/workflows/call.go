package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"

	"strait/internal/crashpoint"
	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// The time a call may take, when the version of the workflow leaves it to the server (protocol 1.0). The budget is
// how long serve() runs code before it answers continue; the timeout is when Strait stops waiting for the answer.
const (
	DefaultHTTPBudget    = 20 * time.Second
	DefaultHTTPTimeout   = 60 * time.Second
	DefaultWorkerBudget  = 5 * time.Minute
	DefaultWorkerTimeout = 15 * time.Minute
	// tokenGrace is how long a run token outlives the timeout of its call, so a save sent just before the
	// timeout still reaches the claim check, which is what refuses a late save.
	tokenGrace = 60 * time.Second
	// MaxJournalBytes is the most of the journal one call carries. The rest is read with GET steps.
	MaxJournalBytes = 1 << 20
	// InlineBytes is the largest value the client may put in a save.
	InlineBytes = 262144
)

// The headers of a call that the signature covers or that serve() reads.
const (
	ContentTypeCall           = "application/vnd.strait.workflow-call+json"
	HeaderRunID               = "X-Run-Id"
	HeaderTimestamp           = "X-Strait-Timestamp"
	HeaderSignature           = "X-Strait-Signature"
	HeaderSignaturePrevious   = "X-Strait-Signature-Previous"
	HeaderRunToken            = "X-Run-Token"
	HeaderDeadline            = "Strait-Deadline"
	HeaderIdempotencyKey      = "Strait-Idempotency-Key"
	HeaderRefusal             = "Strait-Refusal"
	deadlineFormat            = "2006-01-02T15:04:05.000Z"
	errTextLimitBytes         = 512
	failureReasonTimeout      = domain.FailureReasonUnreachable
	failureReasonBadAnswer    = domain.FailureReasonJobError
	failureReasonServerAnswer = domain.FailureReasonJobError
)

// CallToken is the run token of one call. It is a run token as every SDK route reads it, with the tenant of the
// run and its step limit, so a save is checked without a read of the run.
type CallToken struct {
	straitcrypto.RunTokenClaims

	ProjectID     string `json:"pid"`
	EnvironmentID string `json:"eid"`
	MaxSteps      int    `json:"max_steps,omitempty"`
	Workflow      bool   `json:"wf"`
	// Cleanup marks the call of a cleanup run: it saves only steps of type cleanup, and may read the journal of
	// the run whose cleanups it carries out (specs/workflowcleanup, NoNewStep).
	Cleanup bool `json:"cleanup,omitempty"`
	// Traceparent is the span of the call, so the spans of the steps it saves are in the trace of the run whatever
	// headers the customer's code sends.
	Traceparent string `json:"tp,omitempty"`
}

// SignCallToken signs a token for one call that stops working at expiresAt.
func SignCallToken(key string, token CallToken, now, expiresAt time.Time) (string, error) {
	if key == "" {
		return "", straitcrypto.ErrMissingSecret
	}
	token.Issuer = domain.RunTokenIssuer
	token.IssuedAt = jwt.NewNumericDate(now)
	token.ExpiresAt = jwt.NewNumericDate(expiresAt)
	token.Workflow = true
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, token).SignedString([]byte(key))
	if err != nil {
		return "", fmt.Errorf("sign call token: %w", err)
	}
	return signed, nil
}

// errNotCallToken is a valid run token that was not made for a call of a workflow run.
var errNotCallToken = errors.New("the token is not the token of a workflow call")

// ParseCallToken checks a call token: its signature, issuer and expiry, and that a call made it.
func ParseCallToken(key, raw string, now func() time.Time) (*CallToken, error) {
	if key == "" {
		return nil, straitcrypto.ErrMissingSecret
	}
	token := &CallToken{}
	parsed, err := jwt.ParseWithClaims(raw, token, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return []byte(key), nil
	}, jwt.WithExpirationRequired(), jwt.WithIssuer(domain.RunTokenIssuer), jwt.WithTimeFunc(now),
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}))
	if err != nil {
		return nil, fmt.Errorf("parse call token: %w", err)
	}
	if !parsed.Valid || !token.Workflow || token.Subject == "" || token.ProjectID == "" || token.Claim < 1 {
		return nil, errNotCallToken
	}
	return token, nil
}

// Caller returns who saves with this token.
func (t *CallToken) Caller() Caller {
	return Caller{
		RunID: t.Subject, ProjectID: t.ProjectID, EnvironmentID: t.EnvironmentID,
		Attempt: t.Attempt, Claim: t.Claim, AssignmentID: t.AssignmentID, MaxSteps: t.MaxSteps,
		Cleanup: t.Cleanup, Traceparent: t.Traceparent,
	}
}

// CallBody is what Strait sends to serve() (schemas/call.json).
type CallBody struct {
	Protocol       string           `json:"protocol"`
	RunID          string           `json:"run_id"`
	Workflow       string           `json:"workflow"`
	CodeVersion    string           `json:"code_version"`
	Claim          int64            `json:"claim"`
	Attempt        int              `json:"attempt"`
	IdempotencyKey string           `json:"idempotency_key"`
	BudgetMs       int64            `json:"budget_ms"`
	TimeoutMs      int64            `json:"timeout_ms"`
	Deadline       string           `json:"deadline,omitempty"`
	Input          json.RawMessage  `json:"input,omitempty"`
	InputRef       *domain.ValueRef `json:"input_ref,omitempty"`
	Journal        []JournalStep    `json:"journal"`
	Steps          int              `json:"steps"`
	Next           string           `json:"next,omitempty"`
	Seen           int              `json:"seen,omitempty"`
	Limits         CallLimits       `json:"limits"`
	Cleanup        *CleanupCall     `json:"cleanup,omitempty"`
}

// CallLimits are the limits the client checks before it saves.
type CallLimits struct {
	InlineBytes int `json:"inline_bytes"`
	Steps       int `json:"steps"`
	Branches    int `json:"branches"`
}

// CallStore is what the engine reads and writes for a call.
type CallStore interface {
	GetWorkflowCallRun(ctx context.Context, runID string) (*store.WorkflowCallRun, error)
	ReadWorkflowJournal(ctx context.Context, scope store.ProjectScope, runID string, after uuid.UUID, maxBytes int) (store.JournalPage, error)
	OpenWorkflowEndpoint(ctx context.Context, scope store.TenantScope, endpointID string) (store.WorkflowSigningSecrets, error)
	EndWorkflowCall(ctx context.Context, scope store.ProjectScope, end store.WorkflowCallEnd, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error)
}

var _ CallStore = (*store.Queries)(nil)

// Engine makes the calls of workflow runs over HTTP.
type Engine struct {
	db          CallStore
	client      *http.Client
	runTokenKey string
	// requireTLS refuses an endpoint that is not https at the call, as ENDPOINT_REQUIRE_TLS does for jobs.
	requireTLS bool
	now        func() time.Time
	random     func() float64
	// workers sends the calls of runs served by workers. Nil leaves them to their lease.
	workers dispatch.WorkflowWorkers
	limits  *LimitsCache
}

// EngineConfig configures an Engine.
type EngineConfig struct {
	RunTokenKey string
	// AllowPrivateEndpoints lets local development call private addresses.
	AllowPrivateEndpoints bool
	// RequireTLS is ENDPOINT_REQUIRE_TLS: a run whose endpoint is not https fails without a call, even when the
	// endpoint was registered before the setting.
	RequireTLS bool
	// Client replaces the guarded client, in tests only. It must have a transport of its own.
	Client *http.Client
	Now    func() time.Time
	Random func() float64
	// Workers sends the calls of runs whose version runs on workers. Without it such a run keeps its claim.
	Workers dispatch.WorkflowWorkers
	// Limits are the limits of each project, which every call carries. Nil gives every project the defaults.
	Limits *LimitsCache
}

// errNoTransport is a client that would send through net/http's default transport, which has no SSRF guard.
var errNoTransport = errors.New("the workflow engine needs a client with its own transport")

// NewEngine returns an engine. Every call goes through the client of dispatch, whose every dial passes the SSRF
// guard and which follows no redirect.
func NewEngine(db CallStore, cfg EngineConfig) (*Engine, error) {
	if cfg.RunTokenKey == "" {
		return nil, fmt.Errorf("new workflow engine: %w", straitcrypto.ErrMissingSecret)
	}
	client := cfg.Client
	if client == nil {
		client = dispatch.NewHTTPClient(dispatch.HTTPClientConfig{AllowPrivateEndpoints: cfg.AllowPrivateEndpoints})
	}
	if client.Transport == nil {
		return nil, errNoTransport
	}
	e := &Engine{
		db:          db,
		client:      client,
		runTokenKey: cfg.RunTokenKey,
		requireTLS:  cfg.RequireTLS,
		now:         cfg.Now,
		random:      cfg.Random,
		workers:     cfg.Workers,
		limits:      cfg.Limits,
	}
	if e.now == nil {
		e.now = time.Now
	}
	if e.random == nil {
		e.random = rand.Float64
	}
	return e, nil
}

// errEndpointNotHTTPS ends a run whose endpoint is http while ENDPOINT_REQUIRE_TLS is on.
const errEndpointNotHTTPS = "the endpoint URL must use https when ENDPOINT_REQUIRE_TLS is enabled"

// endpointIsHTTPS is httputil.URLIsHTTPS, which this package may not import: an https URL with a host.
func endpointIsHTTPS(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil || u == nil {
		return false
	}
	return u.Scheme == "https" && u.Host != ""
}

// ErrNotHTTPCall is a run whose version runs on a worker: the gateway assigns its calls.
var ErrNotHTTPCall = errors.New("the workflow run is not called over HTTP")

// RunCall makes one call of a run that the caller claimed with claim, and ends it. A run that moved on since the
// claim is left alone. The move is the zero move when nothing changed.
func (e *Engine) RunCall(ctx context.Context, runID string, claim int64) (store.WorkflowCallMove, error) {
	open, err := e.openCall(ctx, runID)
	if err != nil {
		return store.WorkflowCallMove{}, fmt.Errorf("run workflow call: %w", err)
	}
	run := open.Run
	if run.Claim != claim || run.State != domain.RunStateRunning {
		return store.WorkflowCallMove{}, nil
	}
	if run.Mode != domain.ExecutionModeHTTP && (run.Mode != domain.ExecutionModeWorker || e.workers == nil) {
		return store.WorkflowCallMove{}, ErrNotHTTPCall
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return store.WorkflowCallMove{}, fmt.Errorf("run workflow call: %w", err)
	}
	ctx, span := startCallSpan(ctx, open)
	defer span.End()
	var end CallEnd
	if run.Mode == domain.ExecutionModeWorker {
		end = e.workerCall(ctx, scope, open)
	} else {
		end = e.call(ctx, scope, open)
	}
	markCallEnd(span, end)
	move, err := e.End(ctx, scope, run, end)
	telemetry.FailSpan(span, err)
	return move, err
}

// End ends the call of run as end says, under the lock of the run (specs/workflowcall).
func (e *Engine) End(ctx context.Context, scope store.ProjectScope, run *store.WorkflowCallRun, end CallEnd) (store.WorkflowCallMove, error) {
	policy, err := parseRetryPolicy(run.Retry)
	if err != nil {
		// A registered policy was checked when it was saved, so this is a run of an old version: use the default.
		policy, _ = parseRetryPolicy(nil)
	}
	d := decider{end: end, policy: policy, now: e.now(), random: e.random(), gone: run.VersionGone}
	write := store.WorkflowCallEnd{
		RunID: run.RunID, Attempt: run.Attempt, Claim: run.Claim, Steps: end.steps(), CountRows: end.countsRows(),
		Charge: callCharge(run, end),
	}
	move, err := e.writeEnd(ctx, scope, write, d.decide)
	if store.RefusedValue(err) {
		// The same end would be refused each time, and the run called again for nothing.
		slog.ErrorContext(ctx, "workflow call: the database refused a value of its end", "run_id", run.RunID, "error", err)
		final := unstorableEnd("the end of the call cannot be stored: the database refused a value of it")
		d.end = CallEnd{Final: &final}
		move, err = e.writeEnd(ctx, scope, write, d.decide)
	}
	if err != nil {
		return store.WorkflowCallMove{}, fmt.Errorf("end workflow call: %w", err)
	}
	recordCallEnd(ctx, move)
	return move, nil
}

const (
	// endRetryFor is how long the end of a call is kept while the database is away. The outcome of the call is
	// only in this process until then. It bounds the tries that hang as well as those that fail at once.
	endRetryFor = 2 * time.Minute
	// endTries tries with endBackoff between them last longer than endRetryFor, which is what ends them.
	endTries = 128
	// endTimeout bounds one try, so that a database that says nothing does not hold the call for ever.
	endTimeout = 30 * time.Second
)

var endBackoff = tick.Backoff{Min: 200 * time.Millisecond, Max: 2 * time.Second}

// callCharge is the cost of a call that went out: the flat cost of a call of its dispatch mode, which is also
// what its claim reserved when the workflow has no estimate. A call reports no spend of its own in protocol 1.0.
func callCharge(run *store.WorkflowCallRun, end CallEnd) *store.WorkflowCallCharge {
	if !end.sent() {
		return nil
	}
	if run.Mode == domain.ExecutionModeWorker {
		return &store.WorkflowCallCharge{AmountMicroUSD: domain.WorkerRunCostMicroUSD, Mode: string(domain.ExecutionModeWorker)}
	}
	return &store.WorkflowCallCharge{AmountMicroUSD: domain.HTTPRunCostMicroUSD, Mode: string(domain.ExecutionModeHTTP)}
}

// RefuseCall ends the claim of a run that its cost budgets refused before any call: the run fails, as a job run
// a budget blocks does. A run that moved on since the claim is left alone.
func (e *Engine) RefuseCall(ctx context.Context, runID string, claim int64, reason string) (store.WorkflowCallMove, error) {
	return e.endUncalled(ctx, runID, claim, store.WorkflowCallMove{
		To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: reason,
	})
}

// DeferCall gives back the claim of a run whose admission could not be decided: the run is queued again, due
// delay after now by the database clock, and spends no attempt.
func (e *Engine) DeferCall(ctx context.Context, runID string, claim int64, delay time.Duration) (store.WorkflowCallMove, error) {
	return e.endUncalled(ctx, runID, claim, store.WorkflowCallMove{To: domain.RunStateQueued, DueIn: delay})
}

// CheckLimits returns the move that ends a run no call can run: a chain of invokes deeper than MaxInvokeDepth, or
// an inline input larger than a row may hold.
func CheckLimits(run *store.WorkflowCallRun) *store.WorkflowCallMove {
	switch {
	case run.LineageDepth > MaxInvokeDepth:
		return &store.WorkflowCallMove{
			To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable,
			Error: fmt.Sprintf("the run is %d invokes deep, more than %d", run.LineageDepth, MaxInvokeDepth),
		}
	case len(run.Payload) > MaxInlineResult:
		return &store.WorkflowCallMove{
			To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable,
			Error: fmt.Sprintf("the input has %d bytes, more than %d", len(run.Payload), MaxInlineResult),
		}
	}
	return nil
}

// Durations returns the budget and the timeout of a call of run over HTTP or on a worker.
func Durations(run *store.WorkflowCallRun) (budget, timeout time.Duration) {
	budget, timeout = DefaultHTTPBudget, DefaultHTTPTimeout
	if run.Mode == domain.ExecutionModeWorker {
		budget, timeout = DefaultWorkerBudget, DefaultWorkerTimeout
	}
	if run.Budget > 0 {
		budget = run.Budget
	}
	if run.Timeout > 0 {
		timeout = run.Timeout
	}
	// serve() must have time to answer after its budget ran out.
	budget = min(budget, timeout)
	if run.DeadlineAt != nil {
		if left := time.Until(*run.DeadlineAt); left > 0 && left < timeout {
			timeout = left
			budget = min(budget, timeout)
		}
	}
	return budget, timeout
}

// Body builds the call: the run, the first page of its journal and the limits.
func (e *Engine) Body(ctx context.Context, scope store.ProjectScope, run *store.WorkflowCallRun, budget, timeout time.Duration) ([]byte, error) {
	page, err := e.db.ReadWorkflowJournal(ctx, scope, run.RunID, uuid.Nil, MaxJournalBytes)
	body, _, err := e.encodeBody(ctx, scope, &store.WorkflowCallOpen{Run: run, Journal: page, JournalErr: err}, budget, timeout)
	return body, err
}

// writeEnd writes the end of a call, again while the database does not answer. A try after one that committed
// finds that the claim no longer holds the run: it charges nothing, moves nothing and returns the zero move
// (specs/workflowcall, CompleteAnswerLost).
func (e *Engine) writeEnd(ctx context.Context, scope store.ProjectScope, end store.WorkflowCallEnd, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	return guard.Timeout(endRetryFor, guard.Retry(
		guard.RetryPolicy{Attempts: endTries, Backoff: endBackoff, RetryIf: store.RetryableWriteError},
		guard.Timeout(endTimeout, func(ctx context.Context) (store.WorkflowCallMove, error) {
			return e.db.EndWorkflowCall(ctx, scope, end, decide)
		})))(ctx)
}

// encodeBody returns the encoded call and its limits, which the token of the call repeats.
func (e *Engine) encodeBody(ctx context.Context, scope store.ProjectScope, open *store.WorkflowCallOpen, budget, timeout time.Duration) ([]byte, CallLimits, error) {
	call, err := e.callBody(ctx, scope, open, budget, timeout)
	if err != nil {
		return nil, CallLimits{}, err
	}
	body, err := json.Marshal(call)
	if err != nil {
		return nil, CallLimits{}, fmt.Errorf("encode the call: %w", err)
	}
	return body, call.Limits, nil
}

// callBody is the call that Body encodes, which a worker gets as TaskAssignment.workflow_call. The journal is the
// page the open read.
func (e *Engine) callBody(ctx context.Context, scope store.ProjectScope, open *store.WorkflowCallOpen, budget, timeout time.Duration) (CallBody, error) {
	if open.JournalErr != nil {
		return CallBody{}, fmt.Errorf("read the journal: %w", open.JournalErr)
	}
	run, page := open.Run, open.Journal
	publicID, err := publicRunID(run.RunID)
	if err != nil {
		return CallBody{}, err
	}
	limits, err := e.limits.of(ctx, scope)
	if err != nil {
		return CallBody{}, err
	}
	call := CallBody{
		Protocol: ProtocolVersion, RunID: publicID, Workflow: run.Workflow, CodeVersion: run.CodeVersion,
		Claim: run.Claim, Attempt: run.Attempt, IdempotencyKey: run.IdempotencyKey,
		BudgetMs: budget.Milliseconds(), TimeoutMs: timeout.Milliseconds(),
		Input: run.Payload, InputRef: run.PayloadRef,
		Steps: page.Total, Seen: run.WaitsResolved,
		Limits: CallLimits{InlineBytes: InlineBytes, Steps: limits.Steps, Branches: limits.Branches},
	}
	if run.PayloadRef != nil {
		call.Input = nil
	}
	if run.DeadlineAt != nil {
		call.Deadline = run.DeadlineAt.UTC().Format(deadlineFormat)
	}
	if call.Journal, err = journalStepsOf(page.Rows); err != nil {
		return CallBody{}, err
	}
	if page.Next != nil {
		call.Next = KeyText(*page.Next)
	}
	if err := e.addCleanup(ctx, scope, run, &call); err != nil {
		return CallBody{}, err
	}
	if run.IdempotencyKey == "" {
		// A run triggered without a key still needs one that is the same in every call (call.json: 1 to 128
		// characters). The run is changed too, because the header of the call copies the body.
		run.IdempotencyKey, call.IdempotencyKey = publicID, publicID
	}
	return call, nil
}

// callOpener reads the run of a call, the endpoint of its version and the first page of its journal in one round
// trip. *store.Queries is one; a CallStore that is not makes the three reads apart.
type callOpener interface {
	OpenWorkflowCall(ctx context.Context, runID string, maxBytes int) (*store.WorkflowCallOpen, error)
}

var _ callOpener = (*store.Queries)(nil)

// openCall reads what a call of the run needs, after the claim committed.
func (e *Engine) openCall(ctx context.Context, runID string) (*store.WorkflowCallOpen, error) {
	if opener, ok := e.db.(callOpener); ok {
		return opener.OpenWorkflowCall(ctx, runID, MaxJournalBytes)
	}
	run, err := e.db.GetWorkflowCallRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	open := &store.WorkflowCallOpen{Run: run}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	open.Journal, open.JournalErr = e.db.ReadWorkflowJournal(ctx, scope, run.RunID, uuid.Nil, MaxJournalBytes)
	if run.Mode == domain.ExecutionModeHTTP {
		open.Endpoint, open.EndpointErr = e.db.OpenWorkflowEndpoint(ctx, scope, run.EndpointID)
	}
	return open, nil
}

// call sends one call and reads its answer. Every way it can fail becomes a CallEnd: only the end of the call
// changes the run.
func (e *Engine) call(ctx context.Context, scope store.ProjectScope, open *store.WorkflowCallOpen) CallEnd {
	run := open.Run
	if final := CheckLimits(run); final != nil {
		return CallEnd{Final: final}
	}
	budget, timeout := Durations(run)
	body, limits, err := e.encodeBody(ctx, scope, open, budget, timeout)
	if err != nil {
		return CallEnd{Failure: err, FailureReason: domain.FailureReasonSystemError}
	}
	if open.EndpointErr != nil {
		return CallEnd{Failure: fmt.Errorf("open the endpoint: %w", open.EndpointErr), FailureReason: domain.FailureReasonSystemError}
	}
	secrets := open.Endpoint
	if e.requireTLS && !endpointIsHTTPS(secrets.URL) {
		// The call would carry the run token and the signature over plaintext; no retry can change the address.
		return CallEnd{Final: &store.WorkflowCallMove{
			To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: errEndpointNotHTTPS,
		}}
	}
	now := e.now()
	token, err := SignCallToken(e.runTokenKey, CallToken{
		Subject: run.RunID, Attempt: run.Attempt, Claim: run.Claim,
		ProjectID: run.ProjectID, EnvironmentID: run.EnvironmentID, MaxSteps: limits.Steps,
		Cleanup: run.Cleanup, Traceparent: store.Traceparent(ctx),
	}, now, now.Add(timeout+tokenGrace))
	if err != nil {
		return CallEnd{Failure: err, FailureReason: domain.FailureReasonSystemError}
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := NewCallRequest(callCtx, secrets, body, run, token, now)
	if err != nil {
		return CallEnd{Failure: err, FailureReason: domain.FailureReasonSystemError}
	}
	crashpoint.Hit(crashpoint.WorkflowBeforeCall)
	resp, err := e.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			// The engine stops: the claim stays, and the lease sweep hands the run on.
			return CallEnd{Failure: ctx.Err(), FailureReason: domain.FailureReasonCrash}
		}
		return CallEnd{
			Failure: errors.New("the endpoint did not answer"), FailureReason: failureReasonTimeout,
			NotReached: dispatch.NotReached(err),
		}
	}
	defer resp.Body.Close()
	end := ReadAnswer(resp)
	crashpoint.Hit(crashpoint.WorkflowAfterAnswer)
	return end
}

func publicRunID(runID string) (string, error) {
	id, err := uuid.Parse(runID)
	if err != nil {
		return "", fmt.Errorf("run id: %w", err)
	}
	return domain.EncodeID(domain.IDPrefixRun, id)
}

// NewCallRequest builds the signed POST of a call. The signature covers the timestamp, the run id as sent and the
// body; the deadline and the idempotency key are copies of the body. While a secret rotates, the call is signed
// with both secrets, so serve() accepts it with either.
func NewCallRequest(ctx context.Context, secrets store.WorkflowSigningSecrets, body []byte, run *store.WorkflowCallRun, token string, now time.Time) (*http.Request, error) {
	current := secrets.Current.Reveal()
	if len(current) == 0 {
		return nil, errors.New("the endpoint has no signing secret")
	}
	publicID, err := publicRunID(run.RunID)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, secrets.URL, bytes.NewReader(body))
	if err != nil {
		// The parse error quotes the URL, which may hold a token.
		return nil, errors.New("build the call: invalid endpoint URL")
	}
	timestamp := strconv.FormatInt(now.Unix(), 10)
	req.Header.Set("Content-Type", ContentTypeCall)
	req.Header.Set(HeaderRunID, publicID)
	req.Header.Set(HeaderTimestamp, timestamp)
	req.Header.Set(HeaderSignature, straitcrypto.SignRequest(current, timestamp, publicID, body))
	if previous := secrets.Previous.Reveal(); len(previous) > 0 {
		req.Header.Set(HeaderSignaturePrevious, straitcrypto.SignRequest(previous, timestamp, publicID, body))
	}
	req.Header.Set(HeaderRunToken, token)
	req.Header.Set(HeaderIdempotencyKey, run.IdempotencyKey)
	if run.DeadlineAt != nil {
		req.Header.Set(HeaderDeadline, run.DeadlineAt.UTC().Format(deadlineFormat))
	}
	store.SetTraceHeaders(ctx, req.Header)
	return req, nil
}

// ReadAnswer reads the answer of serve(): an outcome, a refusal, or a failed call. It reads at most
// MaxOutcomeBytes; a longer answer fails the call.
func ReadAnswer(resp *http.Response) CallEnd {
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxOutcomeBytes+1))
	if err != nil {
		return CallEnd{
			Failure: errors.New("the answer could not be read"), FailureReason: failureReasonTimeout,
			NotReached: dispatch.NotReached(err),
		}
	}
	if resp.Header.Get(HeaderRefusal) != "" {
		refusal, err := ParseRefusal(body)
		if err != nil {
			return CallEnd{Failure: err, FailureReason: failureReasonBadAnswer}
		}
		return CallEnd{Refusal: refusal}
	}
	if resp.StatusCode != http.StatusOK {
		return CallEnd{
			Failure:       fmt.Errorf("the endpoint answered %d: %s", resp.StatusCode, clip(body)),
			FailureReason: statusReason(resp.StatusCode),
			NotReached:    proxyFoundNoApp(resp.StatusCode),
		}
	}
	outcome, err := ParseOutcome(body)
	if err != nil {
		return CallEnd{Failure: err, FailureReason: failureReasonBadAnswer}
	}
	return CallEnd{Outcome: outcome}
}

func statusReason(status int) domain.FailureReason {
	if status >= http.StatusInternalServerError || status == http.StatusTooManyRequests || status == http.StatusRequestTimeout {
		return domain.FailureReasonUnreachable
	}
	return failureReasonServerAnswer
}

// proxyFoundNoApp reports a status that a proxy or a load balancer sends when no app is behind it. serve() sends
// none of them. 504 is not one: the app may be there and slow.
func proxyFoundNoApp(status int) bool {
	return status == http.StatusBadGateway || status == http.StatusServiceUnavailable
}

func clip(body []byte) string {
	if len(body) > errTextLimitBytes {
		body = body[:errTextLimitBytes]
	}
	return string(bytes.ToValidUTF8(body, []byte("?")))
}

// endUncalled ends a claim that made no call with move, under the lock of the run, while the claim holds it.
func (e *Engine) endUncalled(ctx context.Context, runID string, claim int64, move store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	run, err := e.db.GetWorkflowCallRun(ctx, runID)
	if err != nil {
		return store.WorkflowCallMove{}, fmt.Errorf("end uncalled workflow claim: %w", err)
	}
	if run.Claim != claim || run.State != domain.RunStateRunning {
		return store.WorkflowCallMove{}, nil
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return store.WorkflowCallMove{}, fmt.Errorf("end uncalled workflow claim: %w", err)
	}
	moved, err := e.writeEnd(ctx, scope, store.WorkflowCallEnd{RunID: run.RunID, Attempt: run.Attempt, Claim: run.Claim},
		func(store.WorkflowCallState) store.WorkflowCallMove { return move })
	if err != nil {
		return store.WorkflowCallMove{}, fmt.Errorf("end uncalled workflow claim: %w", err)
	}
	return moved, nil
}
