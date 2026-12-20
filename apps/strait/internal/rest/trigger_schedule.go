package rest

import (
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

func alignToExecutionWindow(requested *time.Time, now time.Time, expr, tz string) (*time.Time, error) {
	reference := now
	if requested != nil && requested.After(reference) {
		reference = *requested
	}

	opens, err := domain.ExecutionWindowOpensAt(expr, tz, reference)
	if err != nil {
		return nil, err
	}

	if !opens.After(reference) {
		if requested != nil {
			ts := requested.UTC()
			return &ts, nil
		}
		return nil, nil //nolint:nilnil // nil signals "trigger now" with no explicit time.
	}

	opensUTC := opens.UTC()
	return &opensUTC, nil
}

func triggerScheduledAt(
	job *domain.Job,
	projectQuota *store.ProjectQuota,
	requested *time.Time,
	now time.Time,
) (*time.Time, error) {
	if job.ExecutionWindowCron == "" {
		return requested, nil
	}
	timezone := job.Timezone
	if timezone == "" && projectQuota != nil {
		timezone = projectQuota.Timezone
	}
	scheduledAt, err := alignToExecutionWindow(requested, now, job.ExecutionWindowCron, timezone)
	if err != nil {
		return nil, fmt.Errorf("execution window validation failed: %w", err)
	}
	return scheduledAt, nil
}

// triggerTTL is the start deadline a trigger asks for, or zero.
func triggerTTL(req TriggerRequest) time.Duration {
	if req.TTLSecs == nil {
		return 0
	}
	return time.Duration(*req.TTLSecs) * time.Second
}

func (s *Server) defaultRunTTL() time.Duration {
	return time.Duration(s.config.DefaultRunTTLSecs) * time.Second
}

// triggerExpiresAt is the start deadline of the run a trigger would create, for
// the dry run that creates none.
func (s *Server) triggerExpiresAt(job *domain.Job, req TriggerRequest, scheduledAt *time.Time, now time.Time) time.Time {
	due := now
	if scheduledAt != nil && scheduledAt.After(now) {
		due = *scheduledAt
	}
	return runs.StartDeadline(job, triggerTTL(req), s.defaultRunTTL(), due)
}
