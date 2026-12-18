package api

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/danielgtaylor/huma/v2"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/insights"
	"strait/internal/store"
	"strait/internal/usage"
)

// The interfaces below are the limit seams of the API. Each one guards a single
// create or admission path and is optional: a nil seam admits everything, so a
// server built without limits behaves as an unlimited one.
//
// A seam returns nil to admit the call. Any non-nil error rejects it. An error
// that is already a Huma status error (huma.StatusError) is returned to the
// caller unchanged; any other error is logged and answered as a 500 so the
// internals of a limit store never reach the client.

// ProjectCreateLimit decides whether an organization may create another project.
type ProjectCreateLimit interface {
	CheckProjectCreate(ctx context.Context, orgID string) error
}

// DispatchPriorityLimit decides whether a project may dispatch runs at the
// requested priority. It is only consulted for priorities above zero.
type DispatchPriorityLimit interface {
	CheckDispatchPriority(ctx context.Context, projectID string, priority int) error
}

// ResourceLimit guards the create path of a counted resource: jobs, environments, members, log
// drains, notification channels, cron schedules, event waits, and the subscriptions of an
// event source. It is implemented by usage.Service.
type ResourceLimit interface {
	AdmitCreate(ctx context.Context, tx usage.DBTX, scopeID string, key usage.LimitKey) error
	// LockCreate takes the lock of AdmitCreate ahead of it.
	LockCreate(ctx context.Context, tx usage.DBTX, scopeID string, key usage.LimitKey) error
	// AdmitSubscription is AdmitCreate for the subscriptions of one event source.
	AdmitSubscription(ctx context.Context, tx usage.DBTX, projectID, sourceID string) error
}

// EventStoreLimit guards the routes that store an event: a project keeps at most its stored_events limit of them,
// and a new event past it is refused with 429. It is implemented by usage.Service, and the server takes it from
// ServerDeps.ResourceLimit when that value has it.
type EventStoreLimit interface {
	AdmitStoredEvents(ctx context.Context, tx usage.DBTX, projectID string) error
	StoredEvents(ctx context.Context, tx usage.DBTX, projectID string) (usage.StoredEvents, error)
}

// admitStoredEvent refuses a new event of a project at its stored_events limit. Only the public routes that store
// an event ask: an event the server writes for its own waits is never refused.
func (s *Server) admitStoredEvent(ctx context.Context, projectID string) error {
	if s.eventStoreLimit == nil || projectID == "" {
		return nil
	}
	var tx usage.DBTX
	if t, ok := store.TxFromContext(ctx); ok {
		tx = t
	}
	if err := s.eventStoreLimit.AdmitStoredEvents(ctx, tx, projectID); err != nil {
		return limitSeamError("store an event", err)
	}
	return nil
}

// admitCreate refuses a create that would pass the project's limit on key. When the request
// runs in the per-request database transaction, the count and the insert that follows are
// serialized per project inside it, so two creates at limit minus one cannot both pass.
// Without that transaction the count runs on its own connection and the check is a guard
// rather than a hard cap.
func (s *Server) admitCreate(ctx context.Context, projectID string, key usage.LimitKey) error {
	if err := s.shareConfigBefore(ctx, projectID, key); err != nil {
		return err
	}
	if s.resourceLimit == nil || projectID == "" {
		return nil
	}
	var tx usage.DBTX
	if t, ok := store.TxFromContext(ctx); ok {
		tx = t
	}
	if err := s.resourceLimit.AdmitCreate(ctx, tx, projectID, key); err != nil {
		return limitSeamError("create "+string(key), err)
	}
	return nil
}

// lockCreate takes the lock admitCreate takes, ahead of the first of several
// creates one request transaction holds. Without that transaction nothing is held
// between creates, and nothing is locked.
func (s *Server) lockCreate(ctx context.Context, projectID string, key usage.LimitKey) error {
	if err := s.shareConfigBefore(ctx, projectID, key); err != nil {
		return err
	}
	if s.resourceLimit == nil || projectID == "" {
		return nil
	}
	tx, held := store.TxFromContext(ctx)
	if !held {
		return nil
	}
	if err := s.resourceLimit.LockCreate(ctx, tx, projectID, key); err != nil {
		return limitSeamError("lock "+string(key), err)
	}
	return nil
}

// admitSubscription refuses a subscription that would pass the project's
// subscriptions_per_source limit on sourceID. As in admitCreate, the count and the insert
// are serialized inside the per-request database transaction.
func (s *Server) admitSubscription(ctx context.Context, projectID, sourceID string) error {
	if s.resourceLimit == nil {
		return nil
	}
	var tx usage.DBTX
	if t, ok := store.TxFromContext(ctx); ok {
		tx = t
	}
	if err := s.resourceLimit.AdmitSubscription(ctx, tx, projectID, sourceID); err != nil {
		return limitSeamError("create "+string(usage.LimitSubscriptionsPerSource), err)
	}
	return nil
}

// admitEventTrigger refuses a wait that would pass the project's event_triggers limit. tx is
// the transaction that writes the wait, so two waits at limit minus one cannot both pass.
func (s *Server) admitEventTrigger(ctx context.Context, tx usage.DBTX, projectID string) error {
	if s.resourceLimit == nil {
		return nil
	}
	if err := s.resourceLimit.AdmitCreate(ctx, tx, projectID, usage.LimitEventTriggers); err != nil {
		return limitSeamError("create "+string(usage.LimitEventTriggers), err)
	}
	return nil
}

// RetentionLimit reports the retention a deployment configures for a project;
// false means none is configured. It is implemented by usage.Service.
type RetentionLimit interface {
	RetentionDays(projectID string, kind usage.RetentionKind) (int, bool)
}

// checkRetentionLimit refuses settings that would keep data longer than the
// configured limit, which a project caller cannot raise.
func (s *Server) checkRetentionLimit(projectID string, patch domain.ProjectSettingsPatch) error {
	if s.retentionLimit == nil {
		return nil
	}
	if limit, ok := s.retentionLimit.RetentionDays(projectID, usage.RetentionRuns); ok {
		if patch.RetentionRunsDays != nil && *patch.RetentionRunsDays > limit {
			return huma.Error400BadRequest(fmt.Sprintf("retention_runs_days is above the configured limit of %d", limit))
		}
		if patch.RetentionDeadLetterDays != nil && *patch.RetentionDeadLetterDays > limit {
			return huma.Error400BadRequest(fmt.Sprintf("retention_dead_letter_days is above the configured limit of %d", limit))
		}
	}
	if limit, ok := s.retentionLimit.RetentionDays(projectID, usage.RetentionRecord); ok {
		if patch.RetentionRecordDays != nil && *patch.RetentionRecordDays > limit {
			return huma.Error400BadRequest(fmt.Sprintf("retention_record_days is above the configured limit of %d", limit))
		}
		if patch.RetentionRecordForever != nil && *patch.RetentionRecordForever {
			return huma.Error400BadRequest(fmt.Sprintf("retention_record_forever is above the configured limit of %d days", limit))
		}
	}
	return nil
}

// limitSeamError maps an error returned by a limit seam to the error the caller
// sees. check names the seam for the log line.
func limitSeamError(check string, err error) error {
	if _, ok := errors.AsType[huma.StatusError](err); ok {
		return err
	}
	if usageErr := usageAPIError(err); usageErr != nil {
		return usageErr
	}
	return internalError("limit check failed", fmt.Errorf("check %q: %w", check, err))
}

// CostService reads run cost history, per-project cost allocation, and the CSV
// export. It is implemented by usage.CostService.
type CostService interface {
	GetCostHistory(ctx context.Context, orgID string, from, to time.Time) ([]usage.CostHistoryEntry, error)
	GetProjectCosts(ctx context.Context, orgID string, from, to time.Time) ([]usage.ProjectCostEntry, error)
	ExportCostCSV(ctx context.Context, orgID string, from, to time.Time) ([]byte, error)
}

// AnomalyService detects cost spikes and reads and writes an organization's
// anomaly config. It is implemented by insights.Service.
type AnomalyService interface {
	DetectAnomalies(ctx context.Context, orgID string) ([]insights.AnomalyAlert, error)
	GetAnomalyConfig(ctx context.Context, orgID string) (*insights.AnomalyConfigResponse, error)
	SetAnomalyConfig(ctx context.Context, orgID string, warning, critical float64, minAmountMicroUSD *int64) error
}

// checkPipelineStepLimit refuses a pipeline with more steps than the project's pipeline_steps
// limit allows. A pipeline with exactly that many steps is accepted. A project with no limit
// keeps only the fixed cap in validatePipelineSteps.
func (s *Server) checkPipelineStepLimit(projectID string, steps int) error {
	if s.usageReader == nil || projectID == "" {
		return nil
	}
	limit, ok := s.usageReader.PipelineStepLimit(projectID)
	if !ok || steps <= limit {
		return nil
	}
	return usageAPIError(&usage.OverLimitError{
		ProjectID: projectID, Kind: string(usage.LimitPipelineSteps), Limit: int64(limit), Used: int64(steps),
	})
}

// hasJobLimit reports whether the project has a max_jobs setting. One that has none
// creates jobs with no lock and no count. The answer may be as old as the quota
// cache; the create itself reads the setting again.
func (s *Server) hasJobLimit(ctx context.Context, projectID string) (bool, error) {
	quota, err := s.quotaCache.Get(ctx, projectID)
	if errors.Is(err, straitcache.ErrStaleVersion) {
		// Another request is changing the settings now. The create reads them itself.
		return true, nil
	}
	if err != nil {
		return false, internalError("failed to load project quota", err)
	}
	return quota != nil && quota.MaxJobs > 0, nil
}

// lockJobCreate takes the lock a create of a limited project takes, as lockCreate
// does for the configured limits.
func (s *Server) lockJobCreate(ctx context.Context, projectID string) error {
	if _, held := store.TxFromContext(ctx); !held {
		return nil
	}
	limited, err := s.hasJobLimit(ctx, projectID)
	if err != nil || !limited {
		return err
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	if err := s.jobStore().LockJobCreate(ctx, scope); err != nil {
		return internalError("failed to lock the job limit", err)
	}
	return nil
}

// createJobRow inserts the job, within the project's max_jobs setting when it has
// one. A refusal reads as that of the configured jobs limit.
func (s *Server) createJobRow(ctx context.Context, job *domain.Job) error {
	limited, err := s.hasJobLimit(ctx, job.ProjectID)
	if err != nil {
		return err
	}
	if !limited {
		return s.jobStore().CreateJob(ctx, job)
	}
	err = s.jobStore().CreateJobWithinLimit(ctx, job)
	if over, ok := errors.AsType[*store.JobLimitError](err); ok {
		return usageAPIError(&usage.OverLimitError{
			ProjectID: job.ProjectID, Kind: string(usage.LimitJobs), Limit: over.Limit, Used: over.Used,
		})
	}
	return err
}

// admitCreateJob applies the configured job limit, and the cron schedule limit when the job has a cron
// expression, before the job row is inserted.
func (s *Server) admitCreateJob(ctx context.Context, job *domain.Job) error {
	if err := s.admitCreate(ctx, job.ProjectID, usage.LimitJobs); err != nil {
		return err
	}
	return s.admitSchedule(ctx, job.ProjectID, "", job.Cron)
}

// admitSchedule applies the cron schedule limit to a job or pipeline whose cron expression goes from before
// to after. Only a row that gains a schedule counts: changing or removing one adds none.
func (s *Server) admitSchedule(ctx context.Context, projectID, before, after string) error {
	if before != "" || after == "" {
		return nil
	}
	return s.admitCreate(ctx, projectID, usage.LimitCronSchedules)
}
