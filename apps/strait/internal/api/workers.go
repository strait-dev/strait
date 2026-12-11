package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// -- List workers --.

type ListWorkersInput struct {
	Limit  string `query:"limit"`
	Offset string `query:"offset"`
}

type ListWorkersOutput struct {
	Body struct {
		Data    []domain.Worker `json:"data"`
		Offset  int             `json:"offset"`
		HasMore bool            `json:"has_more"`
	}
}

func (s *Server) handleListWorkers(ctx context.Context, input *ListWorkersInput) (*ListWorkersOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	limit, offset, err := parseSimplePagination(input.Limit, input.Offset)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}

	workers, err := s.workerStore().ListWorkersScoped(ctx, scope, "", limit+1, offset)
	if err != nil {
		return nil, internalError("failed to list workers", err)
	}

	hasMore := len(workers) > limit
	if hasMore {
		workers = workers[:limit]
	}

	out := &ListWorkersOutput{}
	out.Body.Data = workers
	out.Body.Offset = offset
	out.Body.HasMore = hasMore
	if out.Body.Data == nil {
		out.Body.Data = []domain.Worker{}
	}
	return out, nil
}

// -- Get worker --.

type GetWorkerInput struct {
	WorkerID string `path:"workerID"`
}

type GetWorkerOutput struct {
	Body *domain.Worker
}

func (s *Server) handleGetWorker(ctx context.Context, input *GetWorkerInput) (*GetWorkerOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	worker, err := s.getProjectWorker(ctx, input.WorkerID, projectID)
	if err != nil {
		return nil, err
	}

	return &GetWorkerOutput{Body: worker}, nil
}

// -- Delete (force-disconnect) worker --.

type DeleteWorkerInput struct {
	WorkerID string `path:"workerID"`
}

type DeleteWorkerOutput struct {
	Body map[string]string
}

var workerDisconnectAckTimeout = 5 * time.Second

func workerDisconnectChannel(projectID, workerID string) string {
	return "worker:disconnect:" + projectID + ":" + workerID
}

func workerDisconnectAckChannel(projectID, workerID string) string {
	return "worker:disconnect_ack:" + projectID + ":" + workerID
}

func (s *Server) workerDisconnectAckTimeout() time.Duration {
	if s == nil {
		return workerDisconnectAckTimeout
	}
	if s.config == nil {
		return workerDisconnectAckTimeout
	}
	if s.config.WorkerDisconnectAckTimeout > 0 {
		return s.config.WorkerDisconnectAckTimeout
	}
	return workerDisconnectAckTimeout
}

func retryAfterSeconds(d time.Duration) string {
	if d <= 0 {
		return "1"
	}
	seconds := int((d + time.Second - time.Nanosecond) / time.Second)
	return strconv.Itoa(max(seconds, 1))
}

func (s *Server) getProjectWorker(ctx context.Context, workerID, projectID string) (*domain.Worker, error) {
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	worker, err := s.workerStore().GetWorkerScoped(ctx, scope, workerID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkerNotFound, "worker not found", "failed to get worker")
	}
	if worker == nil {
		return nil, huma.Error404NotFound("worker not found")
	}
	return worker, nil
}

func (s *Server) handleDeleteWorker(ctx context.Context, input *DeleteWorkerInput) (*DeleteWorkerOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	// Verify the worker exists and belongs to this project (404 to avoid existence leak).
	_, err := s.getProjectWorker(ctx, input.WorkerID, projectID)
	if err != nil {
		return nil, err
	}

	ackSub, err := s.subscribeDisconnectAck(ctx, projectID, input.WorkerID)
	if err != nil {
		return nil, err
	}
	defer ackSub.Close()

	channel := workerDisconnectChannel(projectID, input.WorkerID)
	if pubErr := s.pubsub.Publish(ctx, channel, []byte(input.WorkerID)); pubErr != nil {
		slog.Error("worker force-disconnect: publish failed",
			fieldWorkerID, input.WorkerID,
			fieldError, pubErr,
		)
		return nil, huma.Error503ServiceUnavailable("failed to broadcast disconnect signal")
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkerForceDisconnected, "worker", input.WorkerID, map[string]any{
		fieldWorkerID: input.WorkerID,
		fieldReason:   "operator_requested",
	})

	if err := s.awaitDisconnectAck(ctx, ackSub, projectID, input.WorkerID); err != nil {
		return nil, err
	}

	return &DeleteWorkerOutput{Body: map[string]string{fieldStatus: "disconnected"}}, nil
}

// subscribeDisconnectAck listens for the owning replica's answer before the
// signal is published. Without a publisher the disconnect cannot reach another
// replica, so that fails loudly instead of reporting success.
func (s *Server) subscribeDisconnectAck(ctx context.Context, projectID, workerID string) (*pubsub.Subscription, error) {
	if s.pubsub == nil {
		slog.Error("worker force-disconnect: pubsub publisher not configured",
			fieldWorkerID, workerID,
		)
		return nil, huma.Error503ServiceUnavailable("worker force-disconnect unavailable: pubsub not configured")
	}
	ackChannel := workerDisconnectAckChannel(projectID, workerID)
	ackSub, subErr := s.pubsub.Subscribe(ctx, ackChannel)
	if subErr != nil || ackSub == nil {
		slog.Error("worker force-disconnect: ack subscription failed",
			fieldWorkerID, workerID,
			fieldError, subErr,
		)
		return nil, huma.Error503ServiceUnavailable("worker force-disconnect unavailable: ack subscription failed")
	}
	return ackSub, nil
}

func (s *Server) awaitDisconnectAck(ctx context.Context, ackSub *pubsub.Subscription, projectID, workerID string) error {
	ackTimeout := s.workerDisconnectAckTimeout()
	timer := time.NewTimer(ackTimeout)
	defer timer.Stop()
	select {
	case msg, ok := <-ackSub.Ch:
		if !ok || string(msg) != workerID {
			reason := "ack_worker_mismatch"
			if !ok {
				reason = "ack_channel_closed"
			}
			s.emitAuditEvent(ctx, domain.AuditActionWorkerDeleteTimeout, "worker", workerID, map[string]any{
				fieldWorkerID: workerID,
				"timeout_ms":  ackTimeout.Milliseconds(),
				fieldReason:   reason,
			})
			return disconnectPending(ackTimeout)
		}
		s.emitAuditEvent(ctx, domain.AuditActionWorkerDeleteAcked, "worker", workerID, map[string]any{
			fieldWorkerID: workerID,
		})
		slog.Info("worker force-disconnect acknowledged",
			fieldWorkerID, workerID,
			fieldProjectID, projectID,
			"actor", actorFromContext(ctx),
		)
	case <-timer.C:
		s.emitAuditEvent(ctx, domain.AuditActionWorkerDeleteTimeout, "worker", workerID, map[string]any{
			fieldWorkerID: workerID,
			"timeout_ms":  ackTimeout.Milliseconds(),
		})
		return disconnectPending(ackTimeout)
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func disconnectPending(retryAfter time.Duration) error {
	return huma.ErrorWithHeaders(huma.Error503ServiceUnavailable("worker_disconnect_pending"), http.Header{
		headerRetryAfter: []string{retryAfterSeconds(retryAfter)},
	})
}

// -- List worker tasks --.

type ListWorkerTasksInput struct {
	WorkerID string `path:"workerID"`
	Limit    string `query:"limit"`
	Offset   string `query:"offset"`
}

type ListWorkerTasksOutput struct {
	Body struct {
		Data    []domain.WorkerTask `json:"data"`
		Offset  int                 `json:"offset"`
		HasMore bool                `json:"has_more"`
	}
}

func (s *Server) handleListWorkerTasks(ctx context.Context, input *ListWorkerTasksInput) (*ListWorkerTasksOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	// Confirm worker belongs to this project before exposing tasks.
	_, err := s.getProjectWorker(ctx, input.WorkerID, projectID)
	if err != nil {
		return nil, err
	}

	limit, offset, err := parseSimplePagination(input.Limit, input.Offset)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	tasks, err := s.workerStore().ListWorkerTasksByWorkerScoped(ctx, scope, input.WorkerID, "", limit+1, offset)
	if err != nil {
		return nil, internalError("failed to list worker tasks", err)
	}

	hasMore := len(tasks) > limit
	if hasMore {
		tasks = tasks[:limit]
	}

	out := &ListWorkerTasksOutput{}
	out.Body.Data = tasks
	out.Body.Offset = offset
	out.Body.HasMore = hasMore
	if out.Body.Data == nil {
		out.Body.Data = []domain.WorkerTask{}
	}
	return out, nil
}

// parseSimplePagination parses limit and offset query parameters with sane defaults.
func parseSimplePagination(limitStr, offsetStr string) (pageLimit, pageOffset int, err error) {
	limit := defaultPageLimit
	if limitStr != "" {
		v, err := strconv.Atoi(limitStr)
		if err != nil || v <= 0 {
			return 0, 0, errors.New("limit must be a positive integer")
		}
		if v > maxPageLimit {
			v = maxPageLimit
		}
		limit = v
	}

	offset := 0
	if offsetStr != "" {
		v, err := strconv.Atoi(offsetStr)
		if err != nil || v < 0 {
			return 0, 0, errors.New("offset must be a non-negative integer")
		}
		offset = v
	}

	return limit, offset, nil
}
