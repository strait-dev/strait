//go:build crash

package crash

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workflowclient"
)

// This file is the worker-stream adapter of workflowclient.Transport, for the crash suite. The protocol names
// it as the second adapter; the production client has only the HTTP one. A save travels as a StepSave on the
// worker's stream and its answer comes back as a StepSaveReply, turned into the status and the JSON body that
// the client reads from an HTTP route, so the client's own code decides what each answer means.
//
// A stream that drops while a save waits for its answer does not fail the save: the same save, with the same
// save_id, goes out again on the next stream, as the protocol says a worker does after it connected again.

// statusSuccess is the status of a result that is not a failure.
const statusSuccess = "success"

var errStreamUnsupported = errors.New("the crash stream transport carries run-step saves only")

// streamCall is one call of a workflow run on a worker, and the Transport of its saves.
type streamCall struct {
	w            *WorkflowWorker
	runID        string
	assignmentID string
	claim        int64
	attempt      int32

	mu      sync.Mutex
	nextID  int64
	ids     map[[sha256.Size]byte]int64
	waiting map[int64]chan *workerv1.StepSaveReply

	cancel context.CancelFunc
	// The fields below are guarded by w.mu.
	done     bool
	gone     bool
	result   *workerv1.TaskResult
	sentOn   *streamSession
	reported bool
}

var _ workflowclient.Transport = (*streamCall)(nil)

// Save sends the save and waits for its answer, on the stream that is open, and on the next one if that ends
// first. The same bytes keep the same save_id.
func (c *streamCall) Save(ctx context.Context, body []byte) (status int, answer []byte, err error) {
	var request workflowclient.SaveRequest
	if err := json.Unmarshal(body, &request); err != nil {
		return 0, nil, fmt.Errorf("stream save: read the request: %w", err)
	}
	msg, err := c.stepSave(&request, body)
	if err != nil {
		return 0, nil, err
	}
	reply := make(chan *workerv1.StepSaveReply, 1)
	c.mu.Lock()
	c.waiting[msg.GetSaveId()] = reply
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiting, msg.GetSaveId())
		c.mu.Unlock()
	}()
	for {
		sess, err := c.w.waitSession(ctx)
		if err != nil {
			return 0, nil, err
		}
		if err := sess.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_StepSave{StepSave: msg}}); err != nil {
			// The stream is going down; the next one takes the save.
			select {
			case <-sess.done:
			case <-ctx.Done():
				return 0, nil, fmt.Errorf("stream save: %w", ctx.Err())
			}
			continue
		}
		select {
		case r := <-reply:
			c.w.noteSaves(c, &request, r, sess.gateway)
			if c.w.cfg.DuplicateSaves {
				c.again(ctx, sess, msg, &request, reply)
			}
			return statusOf(r), answerOf(r), nil
		case <-sess.done:
		case <-ctx.Done():
			return 0, nil, fmt.Errorf("stream save: %w", ctx.Err())
		}
	}
}

// Steps is not carried on the stream: the call holds its first page of the journal, and the runs of this
// suite have journals that fit in it.
func (c *streamCall) Steps(context.Context, url.Values) (*workflowclient.Page, error) {
	return nil, errStreamUnsupported
}

func (c *streamCall) Upload(context.Context, []byte) (*workflowclient.ValueRef, error) {
	return nil, errStreamUnsupported
}

func (c *streamCall) Download(context.Context, *workflowclient.ValueRef) ([]byte, error) {
	return nil, errStreamUnsupported
}

// again sends a save that was answered once more, with the same save_id, as a network that delivers a message
// twice does, and records the second answer: the journal must answer it with the rows it has, not as new ones.
func (c *streamCall) again(ctx context.Context, sess *streamSession, msg *workerv1.StepSave, request *workflowclient.SaveRequest, reply chan *workerv1.StepSaveReply) {
	if sess.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_StepSave{StepSave: msg}}) != nil {
		return
	}
	wait := time.NewTimer(duplicateSaveWait)
	defer wait.Stop()
	select {
	case r := <-reply:
		c.w.noteSaves(c, request, r, sess.gateway)
	case <-sess.done:
	case <-ctx.Done():
	case <-wait.C:
	}
}

// duplicateSaveWait is how long a worker waits for the answer to the second copy of a save.
const duplicateSaveWait = 10 * time.Second

func (c *streamCall) deliver(r *workerv1.StepSaveReply) {
	c.mu.Lock()
	ch := c.waiting[r.GetSaveId()]
	c.mu.Unlock()
	if ch == nil {
		return
	}
	select {
	case ch <- r:
	default:
	}
}

// stepSave is the StepSave of a request. A request sent again gets the save_id it had.
func (c *streamCall) stepSave(request *workflowclient.SaveRequest, body []byte) (*workerv1.StepSave, error) {
	key := sha256.Sum256(body)
	c.mu.Lock()
	id, ok := c.ids[key]
	if !ok {
		c.nextID++
		id = c.nextID
		c.ids[key] = id
	}
	c.mu.Unlock()
	msg := &workerv1.StepSave{
		RunId: c.runID, AssignmentId: c.assignmentID, ClaimGeneration: c.claim, SaveId: id, Seen: int32(request.Seen), //nolint:gosec // small counter
	}
	if request.Met != nil {
		met := int32(*request.Met) //nolint:gosec // small counter
		msg.Met = &met
	}
	for i := range request.Steps {
		write, err := stepWriteOf(&request.Steps[i])
		if err != nil {
			return nil, err
		}
		msg.Steps = append(msg.Steps, write)
	}
	return msg, nil
}

func stepWriteOf(s *workflowclient.StepWrite) (*workerv1.StepWrite, error) {
	if s.Wait != nil || len(s.Branches) > 0 {
		return nil, errStreamUnsupported
	}
	w := &workerv1.StepWrite{
		Branch: s.Branch, Name: s.Name, Counter: int32(s.Counter), Type: s.Type, State: s.State, //nolint:gosec // small counter
		Attempt: int32(s.Attempt), TookMs: s.TookMS, ResultJson: s.Result, RetryJson: s.Retry, DecidedBy: s.DecidedBy, //nolint:gosec // small counter
	}
	if s.ResultRef != nil {
		ref, err := valueRefOf(s.ResultRef)
		if err != nil {
			return nil, err
		}
		w.ResultRef = ref
	}
	if s.Error != nil {
		w.Error = stepErrorOf(s.Error)
	}
	return w, nil
}

func valueRefOf(r *workflowclient.ValueRef) (*workerv1.ValueRef, error) {
	sum, err := hex.DecodeString(r.SHA256)
	if err != nil {
		return nil, fmt.Errorf("stream save: the hash of a value is not hex: %w", err)
	}
	return &workerv1.ValueRef{Uri: r.Key, SizeBytes: r.Size, Sha256: sum}, nil
}

func stepErrorOf(e *workflowclient.ErrorBody) *workerv1.StepError {
	out := &workerv1.StepError{
		Type: e.Type, Message: e.Message, Retry: e.Retry, RetryAfterMs: e.RetryAfterMS, DataJson: e.Data, Reason: e.Reason, Cut: e.Cut,
	}
	return out
}

// statusOf is the HTTP status the client reads from a reply: 200 for a save, and for a refusal the status of
// its code in errors.json.
func statusOf(r *workerv1.StepSaveReply) int {
	e := r.GetError()
	if e == nil {
		return http.StatusOK
	}
	switch e.GetCode() {
	case "rate_limited":
		return http.StatusTooManyRequests
	case "claim_lost", "run_ended":
		return http.StatusConflict
	case "internal_error":
		return http.StatusInternalServerError
	case "service_unavailable":
		return http.StatusServiceUnavailable
	case "not_found":
		return http.StatusNotFound
	case "forbidden":
		return http.StatusForbidden
	}
	return http.StatusBadRequest
}

func answerOf(r *workerv1.StepSaveReply) []byte {
	if e := r.GetError(); e != nil {
		body, err := json.Marshal(map[string]any{"error": map[string]any{
			"code": e.GetCode(), "message": e.GetMessage(), "retry_after_ms": e.GetRetryAfterMs(),
		}})
		if err != nil {
			return nil
		}
		return body
	}
	reply := workflowclient.SaveReply{
		Seen: int(r.GetSeen()), More: r.GetMore(), Pause: r.GetPause(), Saved: make([]workflowclient.SavedStep, len(r.GetSaved())),
	}
	for i, s := range r.GetSaved() {
		reply.Saved[i] = savedStepOf(s)
	}
	for _, j := range r.GetResolved() {
		reply.Resolved = append(reply.Resolved, rowOf(j))
	}
	body, err := json.Marshal(reply)
	if err != nil {
		return nil
	}
	return body
}

func savedStepOf(s *workerv1.SavedStep) workflowclient.SavedStep {
	out := workflowclient.SavedStep{
		Fresh: s.GetFresh(), State: s.GetState(), Attempt: int(s.GetAttempt()), Result: jsonOf(s.GetResultJson()),
		ResultRef: refOf(s.GetResultRef()), Error: errorOf(s.GetError()), DecidedBy: s.GetDecidedBy(), TimedOut: s.GetTimedOut(),
		Child: childOf(s.GetChild()),
	}
	if ms := s.GetRetryInMs(); ms != 0 {
		out.RetryInMS = &ms
	}
	return out
}

// rowOf is a row of a journal as a client reads it.
func rowOf(j *workerv1.JournalStep) workflowclient.Row {
	row := workflowclient.Row{
		Branch: j.GetBranch(), Name: j.GetName(), Counter: int(j.GetCounter()), Type: j.GetType(), State: j.GetState(),
		Attempt: int(j.GetAttempt()), Result: jsonOf(j.GetResultJson()), ResultRef: refOf(j.GetResultRef()), Error: errorOf(j.GetError()),
		Order: int(j.GetOrder()), DecidedBy: j.GetDecidedBy(), TimedOut: j.GetTimedOut(), Child: childOf(j.GetChild()),
	}
	if j.GetState() == "running" || j.GetRetryInMs() != 0 {
		ms := j.GetRetryInMs()
		row.RetryInMS = &ms
	}
	return row
}

func jsonOf(b []byte) jsontext.Value {
	if len(b) == 0 {
		return nil
	}
	return jsontext.Value(b)
}

func refOf(r *workerv1.ValueRef) *workflowclient.ValueRef {
	if r == nil {
		return nil
	}
	return &workflowclient.ValueRef{Key: r.GetUri(), Size: r.GetSizeBytes(), SHA256: hex.EncodeToString(r.GetSha256())}
}

func errorOf(e *workerv1.StepError) *workflowclient.ErrorBody {
	if e == nil {
		return nil
	}
	return &workflowclient.ErrorBody{
		Type: e.GetType(), Message: e.GetMessage(), Retry: e.Retry, RetryAfterMS: e.GetRetryAfterMs(), Data: jsonOf(e.GetDataJson()),
		Reason: e.GetReason(), Cut: e.GetCut(),
	}
}

func childOf(c *workerv1.ChildRun) *workflowclient.ChildRun {
	if c == nil {
		return nil
	}
	return &workflowclient.ChildRun{RunID: c.GetRunId(), State: c.GetState()}
}

// callOf is the Call a client runs, from the assignment of a workflow call.
func callOf(a *workerv1.TaskAssignment) (workflowclient.Call, error) {
	wc := a.GetWorkflowCall()
	if wc == nil {
		return workflowclient.Call{}, errors.New("the assignment carries no workflow call")
	}
	if wc.GetNext() != "" || wc.GetCleanup() != nil || a.GetPayloadRef() != nil {
		return workflowclient.Call{}, errStreamUnsupported
	}
	limits := wc.GetLimits()
	call := workflowclient.Call{
		Protocol: workflowclient.Version, RunID: a.GetRunId(), Workflow: wc.GetWorkflow(), CodeVersion: wc.GetCodeVersion(),
		Claim: a.GetClaimGeneration(), Attempt: int64(a.GetAttempt()), IdempotencyKey: a.GetIdempotencyKey(),
		BudgetMS: wc.GetBudgetMs(), TimeoutMS: a.GetTimeoutMs(), Input: jsonOf(a.GetPayloadJson()),
		Journal: make([]workflowclient.Row, 0, len(wc.GetJournal())), Steps: int(wc.GetSteps()), Seen: int(wc.GetSeen()),
		Limits: workflowclient.CallLimits{InlineBytes: int(limits.GetInlineBytes()), Steps: int(limits.GetSteps()), Branches: int(limits.GetBranches())},
	}
	if d := a.GetDeadline(); d != nil {
		call.Deadline = d.AsTime().UTC().Format("2006-01-02T15:04:05.000Z")
	}
	for _, j := range wc.GetJournal() {
		call.Journal = append(call.Journal, rowOf(j))
	}
	return call, nil
}

// resultOf is the answer a worker gives for a call that ended with outcome.
func resultOf(c *streamCall, out *workflowclient.Outcome, took time.Duration) *workerv1.TaskResult {
	status := statusSuccess
	if out.Outcome == workflowclient.OutcomeFailed {
		status = "failed"
	}
	wo := &workerv1.WorkflowOutcome{
		Outcome: out.Outcome, Blocked: out.Blocked, Step: out.Step, CodeVersion: out.CodeVersion, Message: out.Message,
	}
	if out.Met != nil {
		wo.Met = int32(*out.Met) //nolint:gosec // small counter
	}
	if out.Error != nil {
		wo.Error = stepErrorOf(out.Error)
	}
	tr := &workerv1.TaskResult{
		RunId: c.runID, Status: status, OutputJson: out.Output, AssignmentId: c.assignmentID, Attempt: c.attempt,
		ClaimGeneration: c.claim, DurationMs: took.Milliseconds(), WorkflowOutcome: wo,
	}
	if out.Error != nil {
		tr.ErrorMessage = out.Error.Message
	}
	return tr
}

// inFlightOf is how a call is named in a registration: still running, or ended with a result the worker is not
// sure the server took.
func inFlightOf(c *streamCall, done bool, tr *workerv1.TaskResult) *workerv1.InFlightTask {
	t := &workerv1.InFlightTask{
		RunId: c.runID, Status: "running", AssignmentId: c.assignmentID, Attempt: c.attempt, ClaimGeneration: c.claim,
	}
	if done {
		t.Status, t.OutputJson, t.WorkflowOutcome, t.ErrorMessage = tr.GetStatus(), tr.GetOutputJson(), tr.GetWorkflowOutcome(), tr.GetErrorMessage()
		if t.GetStatus() == statusSuccess {
			t.Status = "completed"
		}
		t.DurationMs = tr.GetDurationMs()
	}
	return t
}
