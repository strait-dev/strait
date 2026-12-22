package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
)

// enqueueReserver takes the tokens of many runs on its own, outside any
// transaction of the request.
type enqueueReserver interface {
	ReserveEnqueues(ctx context.Context, projectID string, n int) *queue.EnqueueReservation
}

// reserveBulkBeforeTx takes the enqueue tokens of a bulk trigger before the
// request begins its transaction, one for each item it sends. A batch is larger
// than a lease as a rule, so it would otherwise take them from the project's
// bucket row and lock the row for every other trigger of the project until it
// commits.
//
// Nothing is refused here. A request the bucket cannot serve in full goes on
// without a reservation, because it may create fewer runs than it has items, and
// asks the bucket for those. The caller ends the reservation with
// releaseReservation. A caller without the permission to trigger reserves
// nothing.
func (s *Server) reserveBulkBeforeTx(r *http.Request, projectID string) *queue.EnqueueReservation {
	jobID, bulk := bulkTriggeredJobID(r)
	if s.enqueueReserver == nil || !bulk || !s.hasProjectPermission(r.Context(), domain.PermissionJobsTrigger) {
		return nil
	}
	body, whole := s.peekRequestBody(r)
	if !whole {
		return nil
	}
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(r.Context(), projectID), databaseAdmissionOperationTimeout)
	defer cancel()
	keyed := bytes.Contains(body, []byte(`"idempotency_key"`))
	if !keyed && !s.countsRunsOf(ctx, projectID, jobID) {
		return nil
	}
	return s.enqueueReserver.ReserveEnqueues(ctx, projectID, s.bulkItemCount(body))
}

// releaseReservation gives back the tokens the request did not use, once its
// transaction ended. storedNothing says that the transaction is known to have
// rolled back.
func (s *Server) releaseReservation(ctx context.Context, projectID string, reservation *queue.EnqueueReservation, storedNothing bool) {
	if reservation == nil {
		return
	}
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(context.WithoutCancel(ctx), projectID), databaseAdmissionOperationTimeout)
	defer cancel()
	reservation.Release(ctx, storedNothing)
}

// bulkTriggeredJobID returns the id in the path of a bulk trigger.
func bulkTriggeredJobID(r *http.Request) (string, bool) {
	if !strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/"), "/"+bulkTriggerAction) {
		return "", false
	}
	return triggeredJobID(r)
}

// countsRunsOf reports whether a limit counts the runs of the job, which makes a
// bulk trigger of it spend tokens. It says no for what it cannot read: the
// handler reads the same and answers for it.
func (s *Server) countsRunsOf(ctx context.Context, projectID, jobID string) bool {
	quota, err := s.quotaCache.Get(ctx, projectID)
	if err != nil {
		return false
	}
	if runs.NeedsTransaction(nil, quota) {
		return true
	}
	job, err := findJobWith(ctx, jobID, s.getRunCreationJob)
	return err == nil && runs.NeedsTransaction(job, quota)
}

// bulkItemCount returns how many items a bulk trigger sends, or 0 for a body the
// handler refuses.
func (s *Server) bulkItemCount(body []byte) int {
	var sent struct {
		Items []struct{} `json:"items"`
	}
	if err := json.Unmarshal(body, &sent); err != nil || len(sent.Items) > s.config.MaxBulkTriggerItems {
		return 0
	}
	return len(sent.Items)
}

// peekRequestBody reads the body and leaves the request as it was: the handler
// reads the same bytes, and the same error after them. whole is false when there
// is an error or more than a request may send.
func (s *Server) peekRequestBody(r *http.Request) (body []byte, whole bool) {
	return peekBody(r, s.maxRequestBodySize)
}

// peekBody is peekRequestBody with another size limit.
func peekBody(r *http.Request, limit int64) (body []byte, whole bool) {
	if r.Body == nil {
		return nil, false
	}
	if peeked, ok := r.Body.(*peekedBody); ok && !peeked.touched && peeked.limit == limit {
		return peeked.body, peeked.whole
	}
	sent := r.Body
	body, err := io.ReadAll(io.LimitReader(sent, limit+1))
	var rest io.Reader = sent
	if err != nil {
		rest = failedReader{err: err}
	}
	whole = err == nil && int64(len(body)) <= limit
	r.Body = &peekedBody{Closer: sent, next: io.MultiReader(bytes.NewReader(body), rest), body: body, whole: whole, limit: limit}
	return body, whole
}

// peekedBody is a request body that was read ahead, so another look at it copies nothing.
type peekedBody struct {
	io.Closer

	next  io.Reader
	body  []byte
	whole bool
	limit int64
	// touched is set once somebody reads the body itself.
	touched bool
}

func (b *peekedBody) Read(p []byte) (int, error) {
	b.touched = true
	return b.next.Read(p)
}

type failedReader struct{ err error }

func (f failedReader) Read([]byte) (int, error) { return 0, f.err }
