package workers

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/protobuf/proto"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// The call of a workflow run on a worker. The engine that claimed the run builds the call (a
// workertask.WorkflowCall) and the worker plane sends it the way it sends a job: the same reservation of a
// slot, the same task row, the same wait for the answer and the same cancel. Only the choice of the worker
// differs: it has to list the workflow in the code version of the run (Route.Workflow). The answer goes
// back to the engine as the outcome document of an HTTP call, so one parser reads both transports.

// workflowCallTokenGrace is how long the token of a workflow call outlives the call, so a save sent just
// before the timeout still reaches the claim check, which is what refuses a late save. It is the grace of
// the tokens the workflow engine signs for HTTP calls.
const workflowCallTokenGrace = 60 * time.Second

// workflowOutcomeProtocol is the protocol of the outcome a gateway writes for a TaskResult.workflow_outcome.
// The stream and HTTP share one list of versions (internal/workers/protocol/releases.json), and the outcome
// has the same fields in every version this gateway speaks.
const workflowOutcomeProtocol = "1.0"

// errWorkflowCallMismatch is a task whose encoded call names another workflow or code version than the
// task itself, which the worker was chosen by. It is never sent.
var errWorkflowCallMismatch = errors.New("the workflow call names another workflow or code version than its task")

// WorkflowDispatch sends one call of a workflow run to a worker of this process that serves the workflow in
// the code version of the run, and waits for the answer. It returns the errors of WorkerDispatch:
// ErrNoWorkerForJob when the queue has room on workers that do not serve it.
func (d *WorkerDispatcher) WorkflowDispatch(ctx context.Context, call *workertask.WorkflowCall) (*workertask.Result, error) {
	task, err := newWorkflowTask(call)
	if err != nil {
		return nil, err
	}
	return d.dispatch(task.context(ctx), task.run, task.job, task.route, task.workflow)
}

// WorkflowDispatch sends one call of a workflow run to a worker of any gateway that serves the workflow in
// the code version of the run, and waits for the answer.
func (s *Sender) WorkflowDispatch(ctx context.Context, call *workertask.WorkflowCall) (*workertask.Result, error) {
	task, err := newWorkflowTask(call)
	if err != nil {
		return nil, err
	}
	return s.send(task.context(ctx), task.run, task.job, task.route, task.workflow)
}

// WorkflowDispatch sends the call to a worker of this process, and to one of a gateway when none here
// serves it.
func (l *LocalFirst) WorkflowDispatch(ctx context.Context, call *workertask.WorkflowCall) (*workertask.Result, error) {
	result, err := l.local.WorkflowDispatch(ctx, call)
	if !errors.Is(err, ErrNoWorkerForQueue) {
		return result, err
	}
	// Nothing was sent, and no task is open.
	refusedHere := errors.Is(err, ErrNoWorkerForJob)
	result, err = l.remote.WorkflowDispatch(ctx, call)
	if refusedHere && errors.Is(err, ErrNoWorkerForQueue) {
		return nil, ErrNoWorkerForJob
	}
	return result, err
}

// workflowTask is a workflow call as the dispatch of a job takes it.
type workflowTask struct {
	run      *domain.JobRun
	job      *domain.Job
	route    Route
	workflow *domain.WorkerWorkflowCall
	key      string
	deadline time.Time
}

// errBadWorkflowCall is a call the engine built without what every call needs.
var errBadWorkflowCall = errors.New("worker dispatch: a workflow call names its run, workflow and code version")

func newWorkflowTask(call *workertask.WorkflowCall) (workflowTask, error) {
	if call == nil || call.Run == nil || call.Workflow == "" || call.CodeVersion == "" || len(call.Call) == 0 {
		return workflowTask{}, errBadWorkflowCall
	}
	run := *call.Run
	run.Kind = domain.RunKindWorkflow
	run.ExecutionMode = domain.ExecutionModeWorker
	// The job a workflow call is sent as: the queue of the run's version and the timeout of the call. It has
	// no slug, no version and no signing secret: a workflow call carries no HMAC, the stream is authenticated
	// by TLS and the API key (protocol section 2).
	job := &domain.Job{
		ID:            run.JobID,
		ProjectID:     run.ProjectID,
		EnvironmentID: call.EnvironmentID,
		Queue:         run.QueueName,
		TimeoutSecs:   int(min(math.Ceil(call.Timeout.Seconds()), math.MaxInt32)),
		ExecutionMode: domain.ExecutionModeWorker,
	}
	deadline := time.Now().Add(call.Timeout)
	if run.DeadlineAt != nil && run.DeadlineAt.Before(deadline) {
		deadline = *run.DeadlineAt
	}
	return workflowTask{
		run: &run,
		job: job,
		route: Route{
			ProjectID: run.ProjectID, EnvironmentID: call.EnvironmentID, Queue: run.QueueName,
			Workflow: call.Workflow, CodeVersion: call.CodeVersion,
		},
		workflow: &domain.WorkerWorkflowCall{
			Slug: call.Workflow, CodeVersion: call.CodeVersion, EnvironmentID: call.EnvironmentID,
			MaxSteps: call.MaxSteps, Cleanup: call.Cleanup, Call: call.Call,
		},
		key:      call.IdempotencyKey,
		deadline: deadline,
	}, nil
}

// context carries the idempotency key of the run and the deadline the worker is told.
func (t workflowTask) context(ctx context.Context) context.Context {
	if t.key == "" {
		return ctx
	}
	return WithCall(ctx, t.key, t.deadline)
}

// jobRoute is the route of a job's call.
func jobRoute(run *domain.JobRun, job *domain.Job) Route {
	return Route{
		ProjectID: run.ProjectID, EnvironmentID: job.EnvironmentID, Queue: job.Queue,
		JobSlug: job.Slug,
	}
}

// withWorkflow adds the workflow part to the call of a task. Its token lives as long as the call and its
// grace, as the token of an HTTP call does.
func withWorkflow(call domain.WorkerCall, workflow *domain.WorkerWorkflowCall) domain.WorkerCall {
	if workflow == nil {
		return call
	}
	call.Workflow = workflow
	call.JobSlug, call.JobVersion, call.Signed = "", 0, false
	call.TokenExpiresAt = call.Deadline.Add(workflowCallTokenGrace)
	return call
}

// workflowCallClaims are the claims of a call token: a run token as every SDK route reads it, with the tenant
// of the run and its step limit, so a save is checked without a read of the run. The workflow engine reads it
// with workflows.ParseCallToken; the names must stay those of workflows.CallToken.
type workflowCallClaims struct {
	straitcrypto.RunTokenClaims

	ProjectID     string `json:"pid"`
	EnvironmentID string `json:"eid"`
	MaxSteps      int    `json:"max_steps,omitempty"`
	Workflow      bool   `json:"wf"`
	Cleanup       bool   `json:"cleanup,omitempty"`
}

// workflowAssignment turns the assignment of a task into a workflow call: it carries the journal and the
// limits in workflow_call, and a call token in place of a run token, because the routes the worker reads
// the journal and stores values with take only a call token.
func (s assignmentSigner) workflowAssignment(a *workerv1.TaskAssignment, task *store.GatewayTask, now time.Time) error {
	wf := task.Call.Workflow
	call := &workerv1.WorkflowCall{}
	if err := proto.Unmarshal(wf.Call, call); err != nil {
		return fmt.Errorf("decode workflow call: %w", err)
	}
	if call.GetWorkflow() != wf.Slug || call.GetCodeVersion() != wf.CodeVersion {
		return errWorkflowCallMismatch
	}
	if s.jwtSigningKey == "" {
		return errNoRunTokenKey
	}
	claims := workflowCallClaims{
		Attempt: task.Attempt, Claim: task.Call.Claim, AssignmentID: task.ID,
		ProjectID: task.ProjectID, EnvironmentID: wf.EnvironmentID, MaxSteps: wf.MaxSteps, Workflow: true, Cleanup: wf.Cleanup,
		Subject: task.RunID, Issuer: domain.RunTokenIssuer,
		IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(task.Call.TokenExpiresAt),
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(s.jwtSigningKey))
	if err != nil {
		return fmt.Errorf("sign call token: %w", err)
	}
	a.RunKind = workerv1.RunKind_RUN_KIND_WORKFLOW
	a.JobSlug = ""
	a.WorkflowCall = call
	a.RunTokenJwt = signed
	a.HmacSignature, a.HmacTimestamp = "", ""
	return nil
}

// workflowOutcomeDoc is the outcome document of an HTTP call (schemas/outcome.json), which the gateway
// writes for a TaskResult.workflow_outcome. A field that ends in _json on the stream is the JSON value
// itself here.
type workflowOutcomeDoc struct {
	Protocol    string           `json:"protocol"`
	Outcome     string           `json:"outcome"`
	Met         int32            `json:"met"`
	Output      json.RawMessage  `json:"output,omitempty"`
	OutputRef   *domain.ValueRef `json:"output_ref,omitempty"`
	Blocked     []string         `json:"blocked,omitempty"`
	Error       *stepErrorDoc    `json:"error,omitempty"`
	Step        string           `json:"step,omitempty"`
	Message     string           `json:"message,omitempty"`
	CodeVersion string           `json:"code_version,omitempty"`
}

type stepErrorDoc struct {
	Type         string          `json:"type,omitempty"`
	Message      string          `json:"message"`
	Retry        *bool           `json:"retry,omitempty"`
	RetryAfterMs int64           `json:"retry_after_ms,omitempty"`
	Data         json.RawMessage `json:"data,omitempty"`
	Reason       string          `json:"reason,omitempty"`
	Cut          bool            `json:"cut,omitempty"`
}

// The failures of a workflow answer the gateway cannot hand on. The engine reads them as a call that failed.
const (
	workflowOutcomeRefused   = "the worker answered a workflow call with an output that cannot be used"
	workflowOutcomeUnwritten = "the worker answered a workflow call with an outcome that cannot be encoded"
)

// judgeWorkflowResult is judgeResult for the answer to a workflow call. The outcome and the output of the run
// become the outcome document, stored as the output of the task, and the status says only whether the
// function failed. An output that cannot be used fails the answer instead of dropping the output: a run would
// otherwise complete without it.
func judgeWorkflowResult(message string, tr *workerv1.TaskResult) *workerv1.ErrorDetail {
	outcome := tr.GetWorkflowOutcome()
	refusal := refuseOutput(message, tr)
	tr.WorkflowOutcome, tr.DeclaredError = nil, nil
	if refusal != nil {
		tr.Status, tr.ErrorMessage, tr.OutputJson, tr.OutputRef = wordFailed, workflowOutcomeRefused+": "+refusal.GetMessage(), nil, nil
		return refusal
	}
	doc := workflowOutcomeDoc{
		Protocol: workflowOutcomeProtocol, Outcome: outcome.GetOutcome(), Met: outcome.GetMet(),
		Blocked: outcome.GetBlocked(), Step: outcome.GetStep(), Message: outcome.GetMessage(),
		CodeVersion: outcome.GetCodeVersion(),
	}
	if len(tr.GetOutputJson()) > 0 {
		doc.Output = tr.GetOutputJson()
	}
	if ref := tr.GetOutputRef(); ref != nil {
		doc.OutputRef = &domain.ValueRef{Key: ref.GetUri(), Size: ref.GetSizeBytes(), SHA256: hex.EncodeToString(ref.GetSha256())}
	}
	if e := outcome.GetError(); e != nil {
		doc.Error = &stepErrorDoc{
			Type: e.GetType(), Message: e.GetMessage(), Retry: e.Retry, RetryAfterMs: e.GetRetryAfterMs(),
			Data: e.GetDataJson(), Reason: e.GetReason(), Cut: e.GetCut(),
		}
	}
	body, err := json.Marshal(doc)
	tr.OutputRef = nil
	if err != nil {
		// Data that is not JSON, which the engine refuses too.
		tr.Status, tr.ErrorMessage, tr.OutputJson = wordFailed, workflowOutcomeUnwritten, nil
		return nil
	}
	tr.OutputJson, tr.ErrorMessage = body, ""
	tr.Status = workertask.StatusSuccess
	if doc.Outcome == wordFailed {
		tr.Status, tr.ErrorMessage = wordFailed, outcome.GetError().GetMessage()
	}
	return nil
}
