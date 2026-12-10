package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
)

// A replay never moves the run it is made from. It creates a new run with the
// same input, on the same job version or a chosen newer one, linked back by
// replay_of_run_id.

var (
	errReplayJobMissing  = huma.Error400BadRequest("job not found for run")
	errReplayJobDisabled = huma.Error400BadRequest("job is disabled")
)

// replayRequest is what a caller may choose about one replay.
type replayRequest struct {
	// version is the job version to run, 0 for the original's.
	version int
	route   string
}

// errRunNotReplayable skips a run of a bulk replay that has not ended.
var errRunNotReplayable = errors.New("run is not replayable")

// replayItemError is the reason a bulk replay reports for one run.
func replayItemError(ctx context.Context, runID string, err error) string {
	if errors.Is(err, errReplayJobMissing) || errors.Is(err, errReplayJobDisabled) {
		return "job not found or disabled"
	}
	message, _ := itemFailure(ctx, "bulk replay run", err, "run_id", runID)
	return message
}

// parseReplayVersion reads the version query parameter of a replay.
func parseReplayVersion(raw string) (int, error) {
	if raw == "" {
		return 0, nil
	}
	version, err := strconv.Atoi(raw)
	if err != nil || version <= 0 {
		return 0, huma.Error400BadRequest("version must be a positive integer")
	}
	return version, nil
}

// newReplayRun builds the run that replays original. Priority, tags and the
// concurrency key carry over, so a replay counts against the same limit. The
// idempotency key does not: a replay is a request of its own.
func (s *Server) newReplayRun(ctx context.Context, original *domain.JobRun, request replayRequest) (*domain.JobRun, error) {
	job, err := s.tenantJob(ctx, original.JobID)
	if errors.Is(err, store.ErrJobNotFound) || (err == nil && job == nil) {
		return nil, errReplayJobMissing
	}
	if err != nil {
		return nil, internalError("failed to get job", err)
	}
	if !job.Enabled {
		return nil, errReplayJobDisabled
	}
	if err := s.requireRunTargetAllowed(ctx, original.ProjectID, job); err != nil {
		return nil, err
	}

	version := request.version
	if version == 0 {
		version = original.JobVersion
	}
	if version < original.JobVersion {
		return nil, huma.Error400BadRequest("version must be the run's version or a newer one")
	}
	job, err = s.pinJobVersion(ctx, job, version)
	if err != nil {
		return nil, err
	}

	// The replay is created inside a transaction, which must not wait for the
	// connection a route setup needs.
	if err := s.prepareQueueRoute(ctx, job); err != nil {
		return nil, err
	}

	ttl := time.Duration(job.TimeoutSecs)*time.Second + 60*time.Second
	if job.RunTTLSecs > 0 {
		ttl = time.Duration(job.RunTTLSecs) * time.Second
	}
	expiresAt := time.Now().Add(ttl)

	return &domain.JobRun{
		ID:             uuid.Must(uuid.NewV7()).String(),
		JobID:          original.JobID,
		ProjectID:      original.ProjectID,
		ReplayOfRunID:  original.ID,
		Attempt:        1,
		Payload:        original.Payload,
		TriggeredBy:    domain.TriggerReplay,
		Priority:       original.Priority,
		ConcurrencyKey: original.ConcurrencyKey,
		Tags:           original.Tags,
		JobVersion:     job.Version,
		VersionNamed:   true,
		JobVersionID:   job.VersionID,
		ExecutionMode:  job.ExecutionMode,
		QueueName:      job.Queue,
		CreatedBy:      actorFromContext(ctx),
		ExpiresAt:      &expiresAt,
		Metadata:       applyDefaultRunMetadata(sentryRunMetadata(ctx, request.route, nil), job.DefaultRunMetadata),
	}, nil
}

// queueRoutePreparer is a queue that sets up the route of a job before its first run.
type queueRoutePreparer interface {
	PrepareRouteForJob(ctx context.Context, job *domain.Job) error
}

// prepareQueueRoute sets up the queue route of job's runs. Call it before the
// transaction that enqueues one: that transaction's connection is the one a
// route setup could be waiting for.
func (s *Server) prepareQueueRoute(ctx context.Context, job *domain.Job) error {
	preparer, ok := s.queue.(queueRoutePreparer)
	if !ok {
		return nil
	}
	if err := preparer.PrepareRouteForJob(ctx, job); err != nil {
		if apiErr := enqueueAPIError(err); apiErr != nil {
			return apiErr
		}
		return internalError("failed to prepare queue route", err)
	}
	return nil
}

// replayDeadLetter takes original out of the dead letter queue by creating
// replay. audit, when given, is written in the same transaction.
func (s *Server) replayDeadLetter(ctx context.Context, original, replay *domain.JobRun, audit *domain.AuditEvent) error {
	scope, err := requestScopeIn(ctx, original.ProjectID)
	if err != nil {
		return err
	}
	if audit != nil {
		details, err := json.Marshal(map[string]any{
			"run_id": original.ID,
			"before": map[string]any{"status": original.Status},
			"after":  map[string]any{"replay_run_id": replay.ID},
		})
		if err != nil {
			return fmt.Errorf("marshal audit details: %w", err)
		}
		audit.Details = details
		audit.ProjectID = original.ProjectID
	}
	return s.store.ReplayDeadLetter(ctx, scope, original.ID, audit, func(txCtx context.Context, tx store.DBTX) error {
		return s.queue.EnqueueInTx(txCtx, tx, replay)
	})
}

// replayError maps the failure of a replay to its response.
func replayError(err error) error {
	var status huma.StatusError
	switch {
	case errors.As(err, &status):
		return status
	case errors.Is(err, store.ErrRunNotFound), errors.Is(err, store.ErrProjectNotFound):
		return huma.Error404NotFound("run not found")
	case errors.Is(err, store.ErrRunAlreadyReplayed):
		return huma.Error409Conflict("run was already replayed")
	case errors.Is(err, store.ErrRunConflict):
		return huma.Error409Conflict("run is not in dead_letter status")
	}
	if apiErr := enqueueAPIError(err); apiErr != nil {
		return apiErr
	}
	return internalError("failed to replay run", err)
}
