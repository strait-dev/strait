package workers

import (
	"context"
	"errors"
	"log/slog"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// Stream abuse limits. The malformed-message and stall rules are the decided
// WRK-Q15 values; the rate limit keeps one hostile worker from using more than
// its own stream's share of the gateway.
const (
	// maxMalformedMessagesPerWindow malformed messages inside malformedMessageWindow
	// close the stream. One bad message never does.
	maxMalformedMessagesPerWindow = 5
	malformedMessageWindow        = time.Minute

	// workerSendStallTimeout is how long a worker may stop reading its stream
	// while the send buffer is full before the stream is closed.
	workerSendStallTimeout = 30 * time.Second

	// Per-stream receive rate of everything that streamLimitInterceptor does not count. It
	// is far above what a worker needs: the receive loop waits over it, so gRPC flow
	// control slows a hostile worker instead of losing a result.
	workerMessagesPerSecond = 2000
	workerMessagesBurst     = 4000

	// heartbeatMaxFutureSkew and heartbeatMaxAge bound Heartbeat.timestamp_unix
	// (seconds). A value outside the window is almost always a unit mistake,
	// such as milliseconds sent as seconds.
	heartbeatMaxFutureSkew = 24 * time.Hour
	heartbeatMaxAge        = 30 * 24 * time.Hour

	// truncationMarker ends a text field that was cut at its byte limit.
	truncationMarker = "...[truncated]"
)

// streamCloseError is a typed reason a gateway closes a worker stream. It maps
// to a gRPC status code the worker can act on and to one bounded metric label.
type streamCloseError struct {
	code   codes.Code
	reason string
	msg    string
	// detail is the error code the worker acts on. It is unset for a defect of the
	// server, which has no code.
	detail workerv1.ErrorCode
}

func (e *streamCloseError) Error() string { return e.msg }

// SpanErrorCode names the reason for a span. A defect of the server has none (telemetry.SpanCoder).
func (e *streamCloseError) SpanErrorCode() string {
	if e.detail == workerv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		return ""
	}
	return e.reason
}

// GRPCStatus lets gRPC return the typed code to the worker.
func (e *streamCloseError) GRPCStatus() *status.Status {
	if e.detail == workerv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		return status.New(e.code, e.msg)
	}
	return status.Convert(refusef(e.detail, "%s", e.msg))
}

var (
	errTooManyMalformedMessages = &streamCloseError{
		code:   codes.InvalidArgument,
		reason: "malformed_messages",
		msg:    "too many malformed messages on one stream",
		detail: workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE,
	}
	errWorkerSendStalled = &streamCloseError{
		code:   codes.DeadlineExceeded,
		reason: "stalled",
		msg:    "worker stopped reading its stream",
		detail: workerv1.ErrorCode_ERROR_CODE_STREAM_STALLED,
	}
	errWorkerHeartbeatTimeout = &streamCloseError{
		code:   codes.DeadlineExceeded,
		reason: "heartbeat_timeout",
		msg:    "worker sent nothing for longer than the heartbeat timeout",
		detail: workerv1.ErrorCode_ERROR_CODE_STREAM_STALLED,
	}
	errRegistrationTimeout = &streamCloseError{
		code:   codes.DeadlineExceeded,
		reason: "registration_timeout",
		msg:    "worker sent no registration in time",
		detail: workerv1.ErrorCode_ERROR_CODE_STREAM_STALLED,
	}
	// errStreamReplaced ends the older of two streams with one worker ID. After a
	// reconnect nobody reads it; two live workers that share an ID learn it here.
	errStreamReplaced = &streamCloseError{
		code:   codes.AlreadyExists,
		reason: "replaced",
		msg:    "another stream registered with this worker_id",
		detail: workerv1.ErrorCode_ERROR_CODE_WORKER_ID_IN_USE,
	}
	// errGatewayDraining refuses and ends streams of a process that shuts down.
	errGatewayDraining = &streamCloseError{
		code:   codes.Unavailable,
		reason: string(domain.WorkerStatusDraining),
		msg:    "the server is shutting down; connect again to reach another one",
		detail: workerv1.ErrorCode_ERROR_CODE_DRAINING,
	}
	errCancelUndeliverable = &streamCloseError{
		code:   codes.Unavailable,
		reason: "cancel_undeliverable",
		msg:    "a cancel for a running call could not be queued; reconnect to resync",
		detail: workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE,
	}
)

// malformedWorkerMessageError describes why one worker message was refused. It
// names the field and the rule, never the value, so a token or signature that
// sits in a bad message cannot reach a log line or an error.
type malformedWorkerMessageError struct {
	field  string
	reason string
}

func (e *malformedWorkerMessageError) Error() string {
	return "malformed worker message: " + e.field + " " + e.reason
}

// GRPCStatus reports the refusal as InvalidArgument.
func (e *malformedWorkerMessageError) GRPCStatus() *status.Status {
	return status.New(codes.InvalidArgument, e.Error())
}

// workerMessageKind names one case of the WorkerMessage oneof.
type workerMessageKind string

const (
	workerMessageRegistration workerMessageKind = "registration"
	workerMessageHeartbeat    workerMessageKind = "heartbeat"
	workerMessageTaskResult   workerMessageKind = "task_result"
	workerMessageLogLine      workerMessageKind = "log_line"
	workerMessageAck          workerMessageKind = "ack"
	workerMessageCredits      workerMessageKind = "credits"
	workerMessageTokenRefresh workerMessageKind = "token_refresh"
	workerMessageDrain        workerMessageKind = "drain"
	workerMessageToolCatalog  workerMessageKind = "tool_catalog"
	workerMessageStepSave     workerMessageKind = "step_save"
	// workerMessageUnknown is an unset oneof, a nil case, or a case this server
	// does not know (an unknown field number decodes to an unset oneof).
	workerMessageUnknown workerMessageKind = "unknown"
)

// workerMessageRule is what the gateway does with a message of a registered stream.
type workerMessageRule uint8

const (
	// workerMessageHandle processes the message.
	workerMessageHandle workerMessageRule = iota + 1
	// workerMessageIgnore drops the message with no effect on stream state.
	workerMessageIgnore
	// workerMessageRefuse answers with a typed protocol error that counts
	// toward the malformed-message limit.
	workerMessageRefuse
)

// workerMessageRules is the one table of which messages a registered stream may send. The first
// message of a stream is its registration (workerRegistrationFromFirstMessage). A message missing
// from the table is refused.
var workerMessageRules = map[workerMessageKind]workerMessageRule{
	// A second registration on an open stream is ignored: the registration
	// that opened the stream stays authoritative and no state changes.
	workerMessageRegistration: workerMessageIgnore,
	workerMessageHeartbeat:    workerMessageHandle,
	workerMessageTaskResult:   workerMessageHandle,
	workerMessageLogLine:      workerMessageHandle,
	workerMessageAck:          workerMessageHandle,
	workerMessageTokenRefresh: workerMessageHandle,
	workerMessageDrain:        workerMessageHandle,
	workerMessageStepSave:     workerMessageHandle,
	// Part of protocol 1.0, which this gateway does not act on yet. A worker
	// that sends them is not at fault, so its stream stays open.
	workerMessageCredits:     workerMessageIgnore,
	workerMessageToolCatalog: workerMessageIgnore,
	workerMessageUnknown:     workerMessageRefuse,
}

func workerMessageRuleFor(kind workerMessageKind) workerMessageRule {
	if rule, ok := workerMessageRules[kind]; ok {
		return rule
	}
	return workerMessageRefuse
}

//nolint:gocognit,gocyclo,cyclop // One flat case for each message of the protocol.
func workerMessageKindOf(msg *workerv1.WorkerMessage) workerMessageKind {
	if msg == nil {
		return workerMessageUnknown
	}
	switch p := msg.GetPayload().(type) {
	case *workerv1.WorkerMessage_Registration:
		if p.Registration != nil {
			return workerMessageRegistration
		}
	case *workerv1.WorkerMessage_Heartbeat:
		if p.Heartbeat != nil {
			return workerMessageHeartbeat
		}
	case *workerv1.WorkerMessage_TaskResult:
		if p.TaskResult != nil {
			return workerMessageTaskResult
		}
	case *workerv1.WorkerMessage_LogLine:
		if p.LogLine != nil {
			return workerMessageLogLine
		}
	case *workerv1.WorkerMessage_Ack:
		if p.Ack != nil {
			return workerMessageAck
		}
	case *workerv1.WorkerMessage_Credits:
		if p.Credits != nil {
			return workerMessageCredits
		}
	case *workerv1.WorkerMessage_TokenRefresh:
		if p.TokenRefresh != nil {
			return workerMessageTokenRefresh
		}
	case *workerv1.WorkerMessage_Drain:
		if p.Drain != nil {
			return workerMessageDrain
		}
	case *workerv1.WorkerMessage_ToolCatalog:
		if p.ToolCatalog != nil {
			return workerMessageToolCatalog
		}
	case *workerv1.WorkerMessage_StepSave:
		if p.StepSave != nil {
			return workerMessageStepSave
		}
	}
	return workerMessageUnknown
}

// validateWorkerMessage checks the fields every message of a registered stream
// must carry. It returns a malformedWorkerMessageError that names the field.
func validateWorkerMessage(msg *workerv1.WorkerMessage, now time.Time) error {
	switch p := msg.GetPayload().(type) {
	case *workerv1.WorkerMessage_Heartbeat:
		return validateHeartbeat(p.Heartbeat, now)
	case *workerv1.WorkerMessage_TaskResult:
		return validateTaskResult(p.TaskResult)
	case *workerv1.WorkerMessage_LogLine:
		return requireBoundedID("log_line.run_id", p.LogLine.GetRunId())
	case *workerv1.WorkerMessage_Ack:
		if err := requireBoundedID("ack.id", p.Ack.GetId()); err != nil {
			return err
		}
		if p.Ack.GetAssignmentId() != "" {
			return requireBoundedID("ack.assignment_id", p.Ack.GetAssignmentId())
		}
	case *workerv1.WorkerMessage_TokenRefresh:
		return validateTokenRefresh(p.TokenRefresh)
	}
	return nil
}

func validateTaskResult(tr *workerv1.TaskResult) error {
	if err := requireBoundedID("task_result.run_id", tr.GetRunId()); err != nil {
		return err
	}
	if err := requireBoundedID("task_result.assignment_id", tr.GetAssignmentId()); err != nil {
		return err
	}
	if tr.GetAttempt() <= 0 {
		return &malformedWorkerMessageError{field: "task_result.attempt", reason: "must be positive"}
	}
	if tr.GetDurationMs() < 0 {
		return &malformedWorkerMessageError{field: "task_result.duration_ms", reason: "must not be negative"}
	}
	// declared and reference are statuses the server gives; judgeResult turns them into failed when a worker names
	// them, so the run ends at once instead of waiting out its lease for a result that was dropped (PROTO-020).
	switch tr.GetStatus() {
	case "", protocol.ResultSuccess, protocol.ResultFailed, workertask.StatusAbandoned, workertask.StatusRefused,
		workertask.StatusDeclared, workertask.StatusReference:
		return nil
	default:
		return &malformedWorkerMessageError{field: "task_result.status", reason: "is not a supported status"}
	}
}

func validateHeartbeat(hb *workerv1.Heartbeat, now time.Time) error {
	if hb.GetSlotsAvailable() < 0 || hb.GetSlotsAvailable() > maxSlotsPerWorker {
		return &malformedWorkerMessageError{field: "heartbeat.slots_available", reason: "is out of range"}
	}
	if sentAt := hb.GetSentAt(); sentAt != nil {
		if sentAt.CheckValid() != nil || !heartbeatTimePlausible(sentAt.AsTime(), now) {
			return &malformedWorkerMessageError{field: "heartbeat.sent_at", reason: "is out of range"}
		}
		return nil
	}
	if !heartbeatTimestampPlausible(hb.GetTimestampUnix(), now) {
		return &malformedWorkerMessageError{field: "heartbeat.timestamp_unix", reason: "is out of range (seconds since the epoch)"}
	}
	return nil
}

func validateTokenRefresh(refresh *workerv1.TokenRefresh) error {
	if size := len(refresh.GetToken()); size == 0 || size > maxConnectionTokenBytes {
		return &malformedWorkerMessageError{field: "token_refresh.token", reason: "is missing or too long"}
	}
	return nil
}

func requireBoundedID(field, value string) error {
	if value == "" {
		return &malformedWorkerMessageError{field: field, reason: "is required"}
	}
	if len(value) > maxRunIDLen {
		return &malformedWorkerMessageError{field: field, reason: "exceeds the length limit"}
	}
	return nil
}

// heartbeatTimestampPlausible accepts an unset timestamp (zero) and any value
// within the allowed window of now.
func heartbeatTimestampPlausible(tsSeconds int64, now time.Time) bool {
	if tsSeconds == 0 {
		return true
	}
	return heartbeatTimePlausible(time.Unix(tsSeconds, 0), now)
}

func heartbeatTimePlausible(ts, now time.Time) bool {
	return !ts.After(now.Add(heartbeatMaxFutureSkew)) && !ts.Before(now.Add(-heartbeatMaxAge))
}

// truncateUTF8 cuts s to at most maxBytes bytes at a character boundary, so a
// multi-byte character is never split into invalid UTF-8.
func truncateUTF8(s string, maxBytes int) string {
	if maxBytes < 0 {
		maxBytes = 0
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// truncateWithMarker cuts s to at most maxBytes bytes in total, including the
// truncation marker, at a character boundary.
func truncateWithMarker(s string, maxBytes int) string { //nolint:unparam // The bound is the contract; tests cover it at its edge.
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= len(truncationMarker) {
		return truncateUTF8(truncationMarker, maxBytes)
	}
	return truncateUTF8(s, maxBytes-len(truncationMarker)) + truncationMarker
}

// malformedMessageGuard counts malformed messages inside a sliding window. It
// is used by one receive loop and is not safe for concurrent use.
type malformedMessageGuard struct {
	window time.Duration
	limit  int
	seen   []time.Time
}

// record notes one malformed message and reports whether the limit is reached.
func (g *malformedMessageGuard) record(now time.Time) bool {
	cutoff := now.Add(-g.window)
	kept := g.seen[:0]
	for _, at := range g.seen {
		if at.After(cutoff) {
			kept = append(kept, at)
		}
	}
	kept = append(kept, now)
	g.seen = kept
	return len(g.seen) >= g.limit
}

// messageBucket is a token bucket for one receive loop. It is not safe for
// concurrent use.
type messageBucket struct {
	ratePerSecond float64
	burst         float64
	tokens        float64
	last          time.Time
}

func newMessageBucket(ratePerSecond, burst float64, now time.Time) messageBucket {
	return messageBucket{ratePerSecond: ratePerSecond, burst: burst, tokens: burst, last: now}
}

func (b *messageBucket) refill(now time.Time) {
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = min(b.burst, b.tokens+elapsed*b.ratePerSecond)
		b.last = now
	}
}

// allow takes one token when one is available.
func (b *messageBucket) allow(now time.Time) bool {
	b.refill(now)
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// reserve takes one token and returns how long the caller must wait before
// acting on the message. The wait is zero while the bucket has tokens.
func (b *messageBucket) reserve(now time.Time) time.Duration {
	b.refill(now)
	b.tokens--
	if b.tokens >= 0 {
		return 0
	}
	return time.Duration(-b.tokens / b.ratePerSecond * float64(time.Second))
}

// workerStreamGuard holds the per-stream state of the receive loop: the
// malformed-message count, the rate limits, and the signal that the stream has
// been superseded or revoked.
type workerStreamGuard struct {
	now        func() time.Time
	malformed  malformedMessageGuard
	refreshes  messageBucket
	control    messageBucket
	superseded <-chan struct{}
	// touch records that a message arrived; it feeds the silent-stream check.
	touch func()
	// token takes the refreshes the worker asks for.
	token *streamToken
	// worker is the registration of the stream, nil for a stream without one.
	worker *ConnectedWorker
	// answer tells the worker why a message was refused, nil for a stream without a registration.
	answer func(*workerv1.ErrorDetail)
}

func newWorkerStreamGuard(superseded <-chan struct{}) *workerStreamGuard {
	return newWorkerStreamGuardWithClock(superseded, time.Now)
}

// newWorkerStreamGuardForWorker builds the guard for a registered stream. Its
// revoke signal also ends heartbeats from a replaced stream, and every message
// counts as proof the worker is alive.
func newWorkerStreamGuardForWorker(cw *ConnectedWorker) *workerStreamGuard {
	g := newWorkerStreamGuard(cw.revokeCh)
	g.touch = cw.touchMessage
	g.token = cw.token
	g.worker = cw
	return g
}

func newWorkerStreamGuardWithClock(superseded <-chan struct{}, now func() time.Time) *workerStreamGuard {
	start := now()
	return &workerStreamGuard{
		now:        now,
		malformed:  malformedMessageGuard{window: malformedMessageWindow, limit: maxMalformedMessagesPerWindow},
		refreshes:  newMessageBucket(tokenRefreshesPerSecond, tokenRefreshesBurst, start),
		control:    newMessageBucket(workerMessagesPerSecond, workerMessagesBurst, start),
		superseded: superseded,
	}
}

// admit decides what the receive loop does with msg. It returns true when the
// message must be handled. A non-nil error closes the stream.
func (g *workerStreamGuard) admit(ctx context.Context, workerID string, msg *workerv1.WorkerMessage) (bool, error) {
	if g.touch != nil {
		g.touch()
	}
	kind := workerMessageKindOf(msg)
	switch workerMessageRuleFor(kind) {
	case workerMessageIgnore:
		// Ignored messages keep the forward-companion promise: their fields are not
		// interpreted, so unknown values do not close the stream. The size bound
		// still applies before the transport limit can be reached.
		if proto.Size(msg) > protocol.MaxWorkerMessageBytes {
			return false, g.refuse(workerID, kind, msg, &malformedWorkerMessageError{field: string(kind), reason: "is too large"})
		}
		slog.Debug("grpc worker message ignored on an open stream", fieldWorkerID, workerID, "message", string(kind))
		// Paced like a handled message, so a flood of them cannot spin the loop.
		g.paceControlMessage(ctx, kind, g.now())
		return false, nil
	case workerMessageRefuse:
		return false, g.refuse(workerID, kind, msg, &malformedWorkerMessageError{field: "payload", reason: "is not a message a registered worker may send"})
	case workerMessageHandle:
	}
	if err := g.check(kind, msg); err != nil {
		return false, g.refuse(workerID, kind, msg, err)
	}
	if kind == workerMessageHeartbeat && g.streamSuperseded() {
		// A revoked or replaced stream must not keep a lease alive.
		return false, nil
	}
	now := g.now()
	if !g.paceControlMessage(ctx, kind, now) {
		return false, nil
	}
	return !g.takeTokenRefresh(msg), nil
}

// check refuses a message with a bad field, and a token refresh that comes too
// often: each one reads the database.
func (g *workerStreamGuard) check(kind workerMessageKind, msg *workerv1.WorkerMessage) error {
	now := g.now()
	if kind != workerMessageTaskResult && proto.Size(msg) > protocol.MaxWorkerMessageBytes {
		return &malformedWorkerMessageError{field: string(kind), reason: "is too large"}
	}
	if err := validateWorkerMessage(msg, now); err != nil {
		return err
	}
	if kind == workerMessageTokenRefresh && !g.refreshes.allow(now) {
		return &malformedWorkerMessageError{field: "token_refresh", reason: "is sent too often"}
	}
	return nil
}

// takeTokenRefresh hands a token refresh to the goroutine that owns the token. It
// reports false for every other message.
func (g *workerStreamGuard) takeTokenRefresh(msg *workerv1.WorkerMessage) bool {
	refresh := msg.GetTokenRefresh()
	if refresh == nil {
		return false
	}
	g.token.requestRefresh(refresh.GetToken())
	return true
}

// paceControlMessage waits for the message's turn; false means the stream ended
// first. What the stream's message limit counts has waited there already.
func (g *workerStreamGuard) paceControlMessage(ctx context.Context, kind workerMessageKind, now time.Time) bool {
	if countsTowardMessageLimit(kind) {
		return true
	}
	wait := g.control.reserve(now)
	if wait <= 0 {
		return true
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// refuse drops a message that breaks a rule and tells the worker which one, so a worker whose result was not
// taken does not wait for a run that only ends at its timeout. Too many of them close the stream.
func (g *workerStreamGuard) refuse(workerID string, kind workerMessageKind, msg *workerv1.WorkerMessage, err error) error {
	slog.Warn("grpc worker sent a malformed message",
		fieldWorkerID, workerID,
		"message", string(kind),
		fieldError, err,
	)
	if g.malformed.record(g.now()) {
		return errTooManyMalformedMessages
	}
	// A replaced stream shares its worker id with the one that replaced it, which did not send this.
	if g.answer != nil && !g.streamSuperseded() {
		g.answer(refusalOfMessage(msg, err))
	}
	return nil
}

// refusalOfMessage is the error message for a refused message. A result names its call, unless the ids are what
// is wrong.
func refusalOfMessage(msg *workerv1.WorkerMessage, err error) *workerv1.ErrorDetail {
	refusal := &workerv1.ErrorDetail{Code: workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, Message: err.Error()}
	if malformed, ok := errors.AsType[*malformedWorkerMessageError](err); ok {
		refusal.Field = malformed.field
	}
	tr := msg.GetTaskResult()
	if tr == nil || len(tr.GetRunId()) > maxRunIDLen || len(tr.GetAssignmentId()) > maxRunIDLen {
		return refusal
	}
	refusal.RunId, refusal.AssignmentId = publicRunID(tr.GetRunId()), tr.GetAssignmentId()
	return refusal
}

func (g *workerStreamGuard) streamSuperseded() bool {
	if g.superseded == nil {
		return false
	}
	select {
	case <-g.superseded:
		return true
	default:
		return false
	}
}
