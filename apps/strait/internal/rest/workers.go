package rest

import (
	"context"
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
	Cursor string `query:"cursor"`
}

type ListWorkersOutput struct{ Body Page[domain.Worker] }

func (s *Server) handleListWorkers(ctx context.Context, input *ListWorkersInput) (*ListWorkersOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	limit, offset, err := parseOffsetPagination(input.Limit, input.Cursor)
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

	return &ListWorkersOutput{Body: offsetPage(workers, limit, offset)}, nil
}

// -- Get worker --.

type GetWorkerInput struct {
	WorkerID string `path:"worker_id"`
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
	WorkerID string `path:"worker_id"`
}

type DeleteWorkerOutput struct {
	Body statusAnswer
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

	// The entry is first: a worker is not cut off by a request that the Record does not have. It stays when the worker
	// does not answer in time, because the signal is out by then.
	err = s.createRequiredAuditEvent(ctx, domain.AuditActionWorkerForceDisconnected, "worker", input.WorkerID, map[string]any{
		fieldWorkerID: input.WorkerID,
		fieldReason:   "operator_requested",
	})
	if err != nil {
		return nil, internalError("failed to record the disconnect", err)
	}
	channel := workerDisconnectChannel(projectID, input.WorkerID)
	if pubErr := s.pubsub.Publish(ctx, channel, []byte(input.WorkerID)); pubErr != nil {
		slog.Error("worker force-disconnect: publish failed",
			fieldWorkerID, input.WorkerID,
			fieldError, pubErr,
		)
		return nil, huma.Error503ServiceUnavailable("failed to broadcast disconnect signal")
	}

	commitRequestTxOnServerError(ctx)
	if err := s.awaitDisconnectAck(ctx, ackSub, projectID, input.WorkerID); err != nil {
		return nil, err
	}

	return &DeleteWorkerOutput{Body: statusAnswer{Status: "disconnected"}}, nil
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
	WorkerID string `path:"worker_id"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}

type ListWorkerTasksOutput struct{ Body Page[domain.WorkerTask] }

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

	limit, offset, err := parseOffsetPagination(input.Limit, input.Cursor)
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

	return &ListWorkerTasksOutput{Body: offsetPage(tasks, limit, offset)}, nil
}
