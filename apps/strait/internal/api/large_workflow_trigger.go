package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/workflows"
)

// A workflow input over the inline limit goes to object storage, as the payload of a job does (WFL-006): the
// request is read, checked and its input uploaded as a value of the run it is about to create, before the request
// begins its transaction, so it holds no database connection while it waits for the caller's bytes or for object
// storage. The run takes the value in the transaction that creates it (specs/bigvalue, Take). A trigger whose
// idempotency key already answers with a run returns that run and uploads nothing, as a job trigger does. A trigger
// that still creates no run, such as one that loses its key to a concurrent trigger after the upload, leaves the value
// without an owner, and the sweep deletes it.

// largeWorkflowInput is an input that was stored before the trigger began its transaction, or the earlier run the
// trigger returns without storing it.
type largeWorkflowInput struct {
	// earlier is the run the idempotency key of the trigger answered with before the upload. The other fields are
	// then empty: nothing was stored.
	earlier *domain.WorkflowRun
	// document is the input as the caller sent it, without the space around it.
	document json.RawMessage
	ref      domain.ValueRef
	runID    string
}

type largeWorkflowInputKey struct{}

// largeWorkflowInputOf returns the stored input of the trigger, or nil. Only storeLargePayloads sets it.
func largeWorkflowInputOf(ctx context.Context) *largeWorkflowInput {
	input, _ := ctx.Value(largeWorkflowInputKey{}).(*largeWorkflowInput)
	return input
}

// triggeredWorkflowRef returns the id or the slug in the path of a request that triggers a workflow.
func triggeredWorkflowRef(r *http.Request) (string, bool) {
	if r.Method != http.MethodPost {
		return "", false
	}
	rest, ok := strings.CutPrefix(strings.TrimSuffix(r.URL.Path, "/"), "/v1/workflows/")
	if !ok {
		return "", false
	}
	ref, tail, _ := strings.Cut(rest, "/")
	if ref == "" || ref == "register" || tail != triggerAction {
		return "", false
	}
	return ref, true
}

// mayHoldLargeWorkflowInput reports a workflow trigger over the inline limit from a caller that may trigger
// workflows, on a server with the workflows service. It reads no more than that limit, and only of a body that
// does not say its size.
func (s *Server) mayHoldLargeWorkflowInput(r *http.Request) bool {
	if s.workflows == nil || (r.ContentLength >= 0 && r.ContentLength <= domain.InlineValueLimit) {
		return false
	}
	ctx := r.Context()
	if _, ok := triggeredWorkflowRef(r); !ok || projectIDFromContext(ctx) == "" || !s.hasProjectPermission(ctx, domain.ScopeWorkflowsTrigger) {
		return false
	}
	if r.ContentLength >= 0 {
		return true
	}
	_, small := peekBody(r, domain.InlineValueLimit)
	return !small
}

// serveLargeWorkflowTrigger stores the input of a workflow trigger that is over the inline limit, and passes the
// trigger on with the input taken out of its body. A trigger whose input fits goes on as it was sent.
func (s *Server) serveLargeWorkflowTrigger(w http.ResponseWriter, r *http.Request, next http.Handler) {
	ctx := r.Context()
	projectID := projectIDFromContext(ctx)
	release, ok := s.largeTriggers.take(projectID)
	if !ok {
		writeTypedError(w, r, newTriggerLimit429("too many triggers with a large payload at once, try again"))
		return
	}
	defer release()
	// The bytes of the caller and object storage may take minutes, and largeTriggers bounds how many requests
	// come back to the database without a slot.
	releaseDBAdmission(w)

	body, err := s.readLargeBody(w, r)
	if err != nil {
		writeTypedError(w, r, largeWorkflowInputError(err))
		return
	}
	var req TriggerWorkflowRequest
	if err := decodeJSONBody(bytes.NewReader(body), reflect.ValueOf(&req).Elem()); err != nil {
		writeTypedError(w, r, huma.Error400BadRequest("invalid request body: "+err.Error()))
		return
	}
	document := bytes.TrimSpace(req.Payload)
	if len(document) <= domain.InlineValueLimit {
		setRequestBody(r, body)
		next.ServeHTTP(w, r)
		return
	}
	input, err := s.storeLargeWorkflowInput(ctx, r, &req, document)
	if err != nil {
		s.refuseLargeTrigger(w, r, err)
		return
	}
	req.Payload = nil
	standIn, err := json.Marshal(req)
	if err != nil {
		respondServerError(w, r, "failed to prepare the trigger", err)
		return
	}
	large := r.WithContext(context.WithValue(ctx, largeWorkflowInputKey{}, input))
	setRequestBody(large, standIn)
	next.ServeHTTP(w, large)
}

// storeLargeWorkflowInput refuses what the trigger would refuse anyway, so that nothing is stored for it, returns the
// run an idempotency key already answers with, and otherwise uploads the input as a value of the run the trigger
// creates.
func (s *Server) storeLargeWorkflowInput(ctx context.Context, r *http.Request, req *TriggerWorkflowRequest, document json.RawMessage) (*largeWorkflowInput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	ref, _ := triggeredWorkflowRef(r)
	trigger := workflowTriggerOf(ref, req, r.Header.Get("X-Idempotency-Key"), r.Header.Get("Idempotency-Key"))
	trigger.Payload = document
	runID, earlier, err := s.checkLargeWorkflowTrigger(ctx, scope, trigger)
	if err != nil {
		return nil, err
	}
	if earlier != nil {
		return &largeWorkflowInput{earlier: earlier}, nil
	}
	sum := sha256.Sum256(document)
	putCtx, cancel := context.WithTimeout(ctx, largeTriggerTimeout)
	defer cancel()
	stored, err := s.values.Put(putCtx, store.RunValueOwner(projectIDFromContext(ctx), runID), int64(len(document)),
		hex.EncodeToString(sum[:]), bytes.NewReader(document))
	if err != nil {
		return nil, valueAPIError(err, "failed to store payload")
	}
	return &largeWorkflowInput{document: document, ref: stored, runID: runID}, nil
}

// checkLargeWorkflowTrigger does the database work of a large trigger before its upload, in one bounded context: it
// refuses what the trigger would refuse, returns the run an idempotency key already answers with, and holds the
// limits the trigger holds when it creates the run (admitWorkflowRun), so a project at a run quota or over its daily
// cost budget uploads nothing. The trigger holds the limits again in the transaction that creates the run; this
// check only spares the upload.
func (s *Server) checkLargeWorkflowTrigger(ctx context.Context, scope store.TenantScope, trigger *workflows.TriggerRequest) (string, *domain.WorkflowRun, error) {
	projectID := projectIDFromContext(ctx)
	scoped := store.ProjectScopedContext(ctx, projectID)
	// Each database step gets the admission deadline of its own; the checks of the input between them do not spend it.
	runID, earlier, err := s.workflows.PrepareLargeTrigger(scoped, scope, trigger, databaseAdmissionOperationTimeout)
	if err != nil {
		return "", nil, workflowAPIError(err)
	}
	if earlier != nil {
		return "", earlier, nil
	}
	admitCtx, cancelAdmit := context.WithTimeout(scoped, databaseAdmissionOperationTimeout)
	defer cancelAdmit()
	admit := s.admitWorkflowRun(trigger.Priority)
	err = s.inSavepoint(admitCtx, nil, func(ctx context.Context, tx store.DBTX) error {
		return admit(ctx, tx, projectID)
	})
	if err != nil {
		return "", nil, s.workflowTriggerAPIError(err)
	}
	return runID, nil, nil
}

// workflowTriggerAPIError answers a refusal of a workflow trigger: a limit as every trigger answers it, a typed
// error as it is, and a refusal of the workflows service with its protocol code.
func (s *Server) workflowTriggerAPIError(err error) error {
	if errors.Is(err, runs.ErrLimitReached) || errors.Is(err, runs.ErrAdmissionBusy) {
		return s.triggerLimitAPIError(err, "failed to trigger workflow")
	}
	if statusErr, ok := errors.AsType[huma.StatusError](err); ok {
		return statusErr
	}
	return workflowAPIError(err)
}

// largeWorkflowInputError answers a large trigger that could not be read.
func largeWorkflowInputError(err error) error {
	if tooLarge, ok := errors.AsType[*domain.PayloadTooLargeError](err); ok {
		return workflowAPIError(workflows.PayloadTooLarge(tooLarge))
	}
	return err
}

// workflowTriggerOf is the trigger of a request. ref is the id of the workflow or its slug.
func workflowTriggerOf(ref string, body *TriggerWorkflowRequest, idempotencyHeader, idempotencyAlt string) *workflows.TriggerRequest {
	req := &workflows.TriggerRequest{
		Payload: body.Payload, Priority: body.Priority, ConcurrencyKey: body.ConcurrencyKey,
		StartWithin:    time.Duration(body.TTLSecs) * time.Second,
		IdempotencyKey: firstNonEmpty(body.IdempotencyKey, idempotencyHeader, idempotencyAlt),
	}
	if _, err := uuid.Parse(ref); err == nil {
		req.WorkflowID = ref
	} else {
		req.Slug = ref
	}
	return req
}
