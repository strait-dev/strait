package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"sync"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

const (
	// largeTriggerTimeout bounds the reading of a trigger with a large payload, and its upload.
	largeTriggerTimeout = 2 * time.Minute
	// maxLargeTriggers is how many triggers with a large payload this process holds in memory at a
	// time, and maxProjectLargeTriggers how many of them one project may have.
	maxLargeTriggers        = 16
	maxProjectLargeTriggers = 4
)

// largePayload is a payload that is too large for the row of its run. It was taken out of the request
// and stored before the request began its transaction.
type largePayload struct {
	// document is the payload in canonical form, and hash the hex SHA-256 of it.
	document json.RawMessage
	hash     string
	// runID is the run the value was stored for. ref is nil for a payload that was not stored: the
	// trigger is a dry run, or a run that exists answers it.
	runID string
	ref   *domain.ValueRef
}

type (
	largePayloadsKey      struct{}
	triggerRateCountedKey struct{}
	enqueueAdmittedKey    struct{}
)

// largePayloadOf returns the large payload of item i of the request, or nil. A single trigger is item 0.
func largePayloadOf(ctx context.Context, i int) *largePayload {
	payloads, _ := ctx.Value(largePayloadsKey{}).(map[int]*largePayload)
	return payloads[i]
}

// apply gives run the stored payload.
func (p *largePayload) apply(run *domain.JobRun) {
	if p != nil {
		run.ID, run.Payload, run.PayloadRef = p.runID, nil, p.ref
	}
}

// errTriggerMoved answers a trigger whose large payload was prepared for something that changed since.
func errTriggerMoved() error {
	return huma.Error409Conflict("the job or an earlier run of this trigger changed meanwhile, send the trigger again")
}

// largeTriggerSlots bounds the memory that large triggers take. The zero value is ready.
type largeTriggerSlots struct {
	mu       sync.Mutex
	total    int
	projects map[string]int
}

// take reports false when the process or the project has as many as it may. release ends what take gave.
func (l *largeTriggerSlots) take(projectID string) (release func(), ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.total >= maxLargeTriggers || l.projects[projectID] >= maxProjectLargeTriggers {
		return nil, false
	}
	if l.projects == nil {
		l.projects = make(map[string]int)
	}
	l.total++
	l.projects[projectID]++
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.total--
		l.projects[projectID]--
		if l.projects[projectID] == 0 {
			delete(l.projects, projectID)
		}
	}, true
}

// storeLargePayloads stores the large payloads of a trigger before the request begins its transaction,
// so that it holds no database connection while it waits for the caller's bytes or for object storage.
// The rest of the request then sees the trigger with a short stand-in for the payload.
//
// Only a request that is larger than the inline limit is looked at, and only from a caller that may
// trigger and is within the rate limit of the route: single and bulk are the limits of the two routes.
// Every other request passes as it is, and so does every request without object storage.
func (s *Server) storeLargePayloads(single, bulk func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if !s.values.Configured() {
			return next
		}
		serveSingle := single(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.serveLargeTrigger(w, r, next) }))
		serveBulk := bulk(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.serveLargeBulkTrigger(w, r, next) }))
		serveWorkflow := single(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.serveLargeWorkflowTrigger(w, r, next) }))
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if s.mayHoldLargeWorkflowInput(r) {
				serveWorkflow.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), triggerRateCountedKey{}, true)))
				return
			}
			if !s.mayHoldLargePayload(r) {
				next.ServeHTTP(w, r)
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), triggerRateCountedKey{}, true))
			if isSingleTriggerRequest(r) {
				serveSingle.ServeHTTP(w, r)
				return
			}
			serveBulk.ServeHTTP(w, r)
		})
	}
}

// mayHoldLargePayload reports a trigger over the inline limit from a caller that may trigger. It reads no
// more than that limit, and only of a body that does not say its size.
func (s *Server) mayHoldLargePayload(r *http.Request) bool {
	if r.ContentLength >= 0 && r.ContentLength <= domain.InlineValueLimit {
		return false
	}
	ctx := r.Context()
	if _, ok := triggeredJobID(r); !ok || projectIDFromContext(ctx) == "" || !s.hasProjectPermission(ctx, domain.ScopeJobsTrigger) {
		return false
	}
	if r.ContentLength >= 0 {
		return true
	}
	_, small := peekBody(r, domain.InlineValueLimit)
	return !small
}

// unlessCounted is the rate limit of a trigger route for the requests that storeLargePayloads has not
// counted yet.
func unlessCounted(limit func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		limited := limit(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Context().Value(triggerRateCountedKey{}) != nil {
				next.ServeHTTP(w, r)
				return
			}
			limited.ServeHTTP(w, r)
		})
	}
}

func (s *Server) serveLargeTrigger(w http.ResponseWriter, r *http.Request, next http.Handler) {
	ctx := r.Context()
	projectID := projectIDFromContext(ctx)
	release, ok := s.largeTriggers.take(projectID)
	if !ok {
		writeTypedError(w, r, newTriggerLimit429("too many triggers with a large payload at once, try again"))
		return
	}
	defer release()
	// The bytes of the caller and object storage may take minutes, and largeTriggers bounds how many
	// requests come back to the database without a slot.
	releaseDBAdmission(w)

	body, err := s.readLargeTrigger(w, r)
	if err != nil {
		writeTypedError(w, r, err)
		return
	}
	req, payload, err := decodeLargeTrigger(body)
	if err != nil {
		writeTypedError(w, r, err)
		return
	}
	if payload == nil {
		setRequestBody(r, body)
		next.ServeHTTP(w, r)
		return
	}
	ctx = context.WithValue(ctx, largePayloadsKey{}, map[int]*largePayload{0: payload})
	buffered, err := s.prepareLargeTrigger(ctx, r, req, payload)
	if err != nil {
		s.refuseLargeTrigger(w, r, err)
		return
	}
	if buffered {
		setRequestBody(r, body)
		next.ServeHTTP(w, r)
		return
	}
	large := r.WithContext(ctx)
	if payload.runID != "" {
		if large, ok = s.admitAndStore(ctx, w, r, projectID, payload); !ok {
			return
		}
	}
	// The same trigger has the same stand-in, so an idempotency key still tells a repeat from another
	// request.
	standIn, err := json.Marshal(payload.standInFor(req))
	if err != nil {
		respondServerError(w, r, "failed to prepare the trigger", err)
		return
	}
	setRequestBody(large, standIn)
	next.ServeHTTP(w, large)
}

// admitAndStore takes the enqueue token of the trigger and then stores its payload, so that a project over
// its rate stores nothing. It reports false when it has answered the request.
//
//nolint:contextcheck // admitEnqueueBeforeTx returns a context made from the one of its request, which is ctx.
func (s *Server) admitAndStore(ctx context.Context, w http.ResponseWriter, r *http.Request, projectID string, payload *largePayload) (*http.Request, bool) {
	ctx, ok := s.admitEnqueueBeforeTx(w, r.WithContext(ctx), projectID)
	if !ok {
		return r, false
	}
	ctx = context.WithValue(ctx, enqueueAdmittedKey{}, true)
	if err := s.storeLargePayload(ctx, projectID, payload); err != nil {
		s.refuseLargeTrigger(w, r, err)
		return r, false
	}
	return r.WithContext(ctx), true
}

// decodeLargeTrigger returns the trigger in body and its payload, which is nil when it fits the row of a
// run: what made the body large is something else, such as its white space.
func decodeLargeTrigger(body []byte) (req TriggerRequest, payload *largePayload, err error) {
	if err := decodeJSONBody(bytes.NewReader(body), reflect.ValueOf(&req).Elem()); err != nil {
		return req, nil, huma.Error400BadRequest("invalid request body: " + err.Error())
	}
	document, hash, err := canonicalizePayload(req.Payload)
	if err != nil {
		return req, nil, huma.Error400BadRequest("invalid payload: " + err.Error())
	}
	if len(document) <= domain.InlineValueLimit {
		return req, nil, nil
	}
	if err := domain.CheckValueSize(int64(len(document))); err != nil {
		return req, nil, payloadTooLarge(err)
	}
	return req, &largePayload{document: document, hash: hash}, nil
}

// standInFor is req with a short document that names the payload in place of it.
func (p *largePayload) standInFor(req TriggerRequest) TriggerRequest {
	req.Payload = json.RawMessage(fmt.Sprintf(`{"large_payload":{"sha256":%q,"size":%d}}`, p.hash, len(p.document)))
	return req
}

// readLargeTrigger reads a trigger that may hold the largest payload beside what any request may send.
func (s *Server) readLargeTrigger(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	body, err := s.readLargeBody(w, r)
	if tooLarge, ok := errors.AsType[*domain.PayloadTooLargeError](err); ok {
		return nil, payloadTooLarge(tooLarge)
	}
	return body, err
}

// readLargeBody reads a request that may hold the largest value beside what any request may send. A larger
// one is a *domain.PayloadTooLargeError.
func (s *Server) readLargeBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	limit := domain.MaxValueSize + s.maxRequestBodySize
	if r.ContentLength > limit {
		return nil, &domain.PayloadTooLargeError{Size: r.ContentLength, Limit: domain.MaxValueSize}
	}
	// The read deadline of the server is for small requests. A writer without deadlines keeps it.
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(largeTriggerTimeout))
	var body bytes.Buffer
	if r.ContentLength > 0 {
		body.Grow(int(r.ContentLength) + bytes.MinRead)
	}
	_, err := body.ReadFrom(http.MaxBytesReader(w, r.Body, limit))
	if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return nil, &domain.PayloadTooLargeError{Size: tooLarge.Limit, Limit: domain.MaxValueSize}
	}
	if err != nil {
		return nil, huma.Error400BadRequest("failed to read request body")
	}
	// The upload and the rest of the request count from here.
	valueDeadline(w)
	return body.Bytes(), nil
}

// payloadTooLarge is the refusal of a trigger whose payload no run can have.
func payloadTooLarge(err error) error {
	return triggerRunsAPIError(&runs.InvalidTriggerError{Reason: runs.ReasonPayloadTooLarge, Err: err})
}

// prepareLargeTrigger refuses what the handler would refuse of the request itself, so that nothing is
// stored for it. It gives payload the id of the run to store it for, or none when the trigger creates no
// run. buffered is true for a job that keeps its triggers in a window: they are rows of the window, which
// hold their payload, so the request goes on as it was sent, with the size limit of every request.
func (s *Server) prepareLargeTrigger(ctx context.Context, r *http.Request, req TriggerRequest, payload *largePayload) (buffered bool, err error) {
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(ctx, projectIDFromContext(ctx)), databaseAdmissionOperationTimeout)
	defer cancel()
	jobID, _ := triggeredJobID(r)
	job, err := s.loadTriggerJob(ctx, jobID)
	if err != nil {
		return false, err
	}
	if job.DebounceWindowSecs > 0 || job.BatchWindowSecs > 0 {
		return true, nil
	}
	input := &TriggerJobInput{XIdempotencyKey: r.Header.Get("X-Idempotency-Key"), IdempotencyKeyAlt: r.Header.Get("Idempotency-Key")}
	if job, err = s.checkLargeTrigger(ctx, job, input, req, payload); err != nil {
		return false, err
	}
	key, err := triggerIdempotencyKey(input)
	if err != nil {
		return false, err
	}
	if req.DryRun {
		return false, nil
	}
	if hit, err := s.triggerIdempotencyHit(ctx, job, key); err != nil || hit != nil {
		return false, err
	}
	duplicate, err := s.findRecentDeduplicatedRun(ctx, job, payload.document)
	if err != nil {
		return false, internalError("failed to evaluate payload deduplication", err)
	}
	if duplicate == nil {
		payload.runID = uuid.Must(uuid.NewV7()).String()
	}
	return false, nil
}

// checkLargeTrigger holds the request to what needs no look at other runs, and returns the version of the
// job it runs.
func (s *Server) checkLargeTrigger(ctx context.Context, job *domain.Job, input *TriggerJobInput, req TriggerRequest, payload *largePayload) (*domain.Job, error) {
	settings := payload.standInFor(req)
	if err := s.validateTriggerJobInput(input, &settings); err != nil {
		return nil, err
	}
	job, err := s.pinTriggerVersion(ctx, job, req.Version)
	if err != nil {
		return nil, err
	}
	if err := checkAttemptTimeout("timeout_secs", job, req.TimeoutSecs, req.RunTimeoutSecs); err != nil {
		return nil, err
	}
	if err := validatePayloadAgainstSchema(payload.document, job.PayloadSchema); err != nil {
		return nil, huma.Error400BadRequest("payload validation failed: " + err.Error())
	}
	return job, nil
}

// storeLargePayload uploads payload as a value of its run, which does not exist yet. When the run is not
// created the value has no owner, and the sweep deletes it.
func (s *Server) storeLargePayload(ctx context.Context, projectID string, payload *largePayload) error {
	ctx, cancel := context.WithTimeout(ctx, largeTriggerTimeout)
	defer cancel()
	ref, err := s.values.Put(ctx, store.RunValueOwner(projectID, payload.runID), int64(len(payload.document)), payload.hash,
		bytes.NewReader(payload.document))
	if err != nil {
		return valueAPIError(err, "failed to store payload")
	}
	payload.ref = &ref
	return nil
}

// refuseLargeTrigger answers a trigger that ends before its transaction begins.
func (s *Server) refuseLargeTrigger(w http.ResponseWriter, r *http.Request, err error) {
	if s.databaseAdmission429Enabled() && isRetryableDatabaseAdmissionError(err) {
		respondDatabaseAdmission429(w, r)
		return
	}
	writeTypedError(w, r, err)
}

// serveLargeBulkTrigger stores the large payloads of a bulk trigger. Its size limit is that of every
// request, so it holds few of them, and it goes on as it was sent. What is refused for another reason is
// left to the handler, which answers for it.
func (s *Server) serveLargeBulkTrigger(w http.ResponseWriter, r *http.Request, next http.Handler) {
	body, whole := s.peekRequestBody(r)
	if !whole {
		next.ServeHTTP(w, r)
		return
	}
	var req BulkTriggerRequest
	if err := decodeJSONBody(bytes.NewReader(body), reflect.ValueOf(&req).Elem()); err != nil || s.validateBulkTriggerRequest(req) != nil {
		next.ServeHTTP(w, r)
		return
	}
	payloads, err := s.storeBulkPayloads(r, req.Items)
	if err != nil {
		s.refuseLargeTrigger(w, r, err)
		return
	}
	next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), largePayloadsKey{}, payloads)))
}

// storeBulkPayloads returns the stored payloads by the index of their item, and none when there is nothing
// to store or the handler is going to refuse the request.
func (s *Server) storeBulkPayloads(r *http.Request, items []BulkTriggerItem) (map[int]*largePayload, error) {
	none := map[int]*largePayload{}
	payloads := make(map[int]*largePayload)
	for i := range items {
		if len(items[i].Payload) <= domain.InlineValueLimit {
			continue
		}
		document, hash, err := canonicalizePayload(items[i].Payload)
		if err != nil {
			return none, nil // The handler names the item it refuses.
		}
		if len(document) > domain.InlineValueLimit && domain.CheckValueSize(int64(len(document))) == nil {
			payloads[i] = &largePayload{document: document, hash: hash, runID: uuid.Must(uuid.NewV7()).String()}
		}
	}
	if len(payloads) == 0 {
		return none, nil
	}
	projectID := projectIDFromContext(r.Context())
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(r.Context(), projectID), databaseAdmissionOperationTimeout)
	defer cancel()
	jobID, _ := triggeredJobID(r)
	job, err := s.loadBulkTriggerJob(ctx, jobID)
	if err != nil {
		return nil, err
	}
	if _, refusal := s.readBulkTriggerItems(job, items); refusal != nil {
		return none, nil // An earlier item can be refused by a limit, which the handler answers first.
	}
	for _, payload := range payloads {
		if err := s.storeLargePayload(r.Context(), projectID, payload); err != nil {
			return nil, err
		}
	}
	return payloads, nil
}

// setRequestBody makes body what the rest of the request reads.
func setRequestBody(r *http.Request, body []byte) {
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.TransferEncoding = nil
}
