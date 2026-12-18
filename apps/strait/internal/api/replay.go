package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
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

// errRunNotReplayable skips a run of a bulk replay: one that has not ended, or
// one of a dead letter replay that is not (or no longer) a dead letter.
var errRunNotReplayable = huma.Error409Conflict("run is not replayable")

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

// newReplay is a run that replays another, with the job whose limits it has to pass.
type newReplay struct {
	run *domain.JobRun
	job *domain.Job
}

// newReplayRun builds the run that replays original. Priority, tags and the
// concurrency key carry over, so a replay counts against the same limit. The
// idempotency key does not: a replay is a request of its own.
func (s *Server) newReplayRun(ctx context.Context, original *domain.JobRun, request replayRequest) (*newReplay, error) {
	if err := s.requireRunJobReach(ctx, original.JobID); err != nil {
		return nil, err
	}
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

	return &newReplay{job: job, run: runs.NewRun(job, runs.Spec{
		Run: domain.JobRun{
			ReplayOfRunID:  original.ID,
			Payload:        original.Payload,
			PayloadRef:     original.PayloadRef,
			TriggeredBy:    domain.TriggerReplay,
			Priority:       original.Priority,
			ConcurrencyKey: original.ConcurrencyKey,
			Tags:           original.Tags,
			VersionNamed:   true,
			CreatedBy:      actorFromContext(ctx),
			Metadata:       sentryRunMetadata(ctx, request.route, nil),
		},
		JobDefaults: true,
		DefaultTTL:  s.defaultRunTTL(),
	})}, nil
}

// admitReplay calls create under the limits a trigger of the job passes: the daily cost budget and, counted in the
// transaction create runs in, the run quotas of the project and the rate limit of the job. The priority is the
// original's, which its own trigger admitted. The admission lock comes before every lock of the replay
// (specs/bulk-item-locks, AdmitFirst).
func (s *Server) admitReplay(ctx context.Context, job *domain.Job, create func(context.Context, store.DBTX) error) error {
	var quota *store.ProjectQuota
	if s.quotaCache != nil {
		var err error
		if quota, err = s.quotaCache.Get(ctx, job.ProjectID); err != nil {
			return internalError("failed to load project quota", err)
		}
		if err := s.checkTriggerDailyCostBudget(ctx, job.ProjectID, quota); err != nil {
			return err
		}
	}
	return s.withTriggerLimitGuard(ctx, job, quota, create)
}

// enqueueReplay creates a replay of a run that is no dead letter.
func (s *Server) enqueueReplay(ctx context.Context, replay *newReplay) error {
	return s.admitReplay(ctx, replay.job, func(ctx context.Context, tx store.DBTX) error {
		if tx != nil {
			return s.queue.EnqueueInTx(ctx, tx, replay.run)
		}
		return s.queue.Enqueue(ctx, replay.run)
	})
}

// lockBulkReplayAdmission takes the admission lock of the project before the first item of a bulk replay, when a limit
// counts any of its runs. Each item keeps its locks until the request commits, so an item that takes the admission
// lock after another one enqueued would hold what a trigger waits for while it waits for that trigger. Without a
// request transaction each replay commits on its own and nothing is locked here.
func (s *Server) lockBulkReplayAdmission(ctx context.Context, runIDs []string) error {
	tx, held := store.TxFromContext(ctx)
	if !held {
		return nil
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return err
	}
	var quota *store.ProjectQuota
	if s.quotaCache != nil {
		if quota, err = s.quotaCache.Get(ctx, scope.ProjectID()); err != nil {
			return fmt.Errorf("load project quota: %w", err)
		}
	}
	limited := runs.NeedsTransaction(nil, quota)
	if !limited {
		if limited, err = s.deadLetterStore().HasRateLimitedJob(ctx, scope, runIDs); err != nil {
			return err
		}
	}
	if !limited {
		return nil
	}
	// It waits as long as the request may, not only as long as a trigger does: another bulk replay holds the lock
	// for all of its items.
	if err := store.LockProjectAdmission(ctx, tx, scope.ProjectID()); err != nil {
		return fmt.Errorf("lock project admission: %w", err)
	}
	return nil
}

// replayDeadLetter takes original out of the dead letter queue by creating
// replay. audit, when given, is written in the same transaction.
func (s *Server) replayDeadLetter(ctx context.Context, original *domain.JobRun, replay *newReplay, audit *domain.AuditEvent) error {
	scope, err := requestScopeIn(ctx, original.ProjectID)
	if err != nil {
		return err
	}
	if audit != nil {
		details, err := json.Marshal(markInternalSecret(ctx, map[string]any{
			fieldRunID:  original.ID,
			fieldBefore: map[string]any{fieldStatus: original.Status},
			fieldAfter:  map[string]any{"replay_run_id": replay.run.ID},
		}))
		if err != nil {
			return fmt.Errorf("marshal audit details: %w", err)
		}
		audit.Details = details
		audit.ProjectID = original.ProjectID
	}
	return s.admitReplay(ctx, replay.job, func(ctx context.Context, _ store.DBTX) error {
		return s.deadLetterStore().ReplayDeadLetter(ctx, scope, original.ID, audit, func(txCtx context.Context, tx store.DBTX) error {
			return s.queue.EnqueueInTx(txCtx, tx, replay.run)
		})
	})
}

// replayError maps the failure of a replay to its response.
func (s *Server) replayError(err error) error {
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
	return s.triggerLimitAPIError(err, "failed to replay run")
}
