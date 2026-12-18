package usage

import (
	"context"
	"errors"
	"fmt"
)

// resourceCountSQL counts the rows a project holds of each counted resource. Every query
// takes the project id as $1. LimitProjects is counted per organization and takes the
// organization id. LimitWorkers counts live connections, not rows, and
// LimitSubscriptionsPerSource counts the rows of one event source (AdmitSubscription), so
// neither has a query here.
var resourceCountSQL = map[LimitKey]string{
	LimitJobs:         `SELECT COUNT(*) FROM jobs WHERE project_id = $1`,
	LimitEnvironments: `SELECT COUNT(*) FROM environments WHERE project_id = $1`,
	LimitMembers:      `SELECT COUNT(DISTINCT user_id) FROM project_member_roles WHERE project_id = $1`,
	LimitLogDrains:    `SELECT COUNT(*) FROM log_drains WHERE project_id = $1`,
	LimitChannels:     `SELECT COUNT(*) FROM notification_channels WHERE project_id = $1`,
	LimitCronSchedules: `SELECT
		(SELECT COUNT(*) FROM jobs WHERE project_id = $1 AND cron IS NOT NULL AND cron != '') +
		(SELECT COUNT(*) FROM pipelines WHERE project_id = $1 AND cron IS NOT NULL AND cron != '')`,
	LimitProjects: `SELECT COUNT(*) FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL`,
	LimitEventTriggers: `SELECT COUNT(*) FROM run_waits
		WHERE project_id = $1 AND status = 'waiting' AND source_type = 'job_run'`,
	// The statements that insert and delete events keep this count (migration project_event_counts), so a send
	// does not count up to a million rows.
	LimitStoredEvents: `SELECT COALESCE(sum(stored), 0)::bigint FROM project_event_counts WHERE project_id = $1`,
}

// CountResource counts how many rows of a counted resource scopeID holds, with db. scopeID
// is a project id, or an organization id for LimitProjects.
func CountResource(ctx context.Context, db DBTX, scopeID string, key LimitKey) (int64, error) {
	query, ok := resourceCountSQL[key]
	if !ok {
		return 0, fmt.Errorf("usage: %q has no row count", string(key))
	}
	var n int64
	if err := db.QueryRow(ctx, query, scopeID).Scan(&n); err != nil {
		return 0, fmt.Errorf("count %s: %w", key, err)
	}
	return n, nil
}

// AdmitCreate is AdmitResource with the module's own row count. Call it with the same
// transaction that inserts the row, just before the insert.
func (s *Service) AdmitCreate(ctx context.Context, tx DBTX, scopeID string, key LimitKey) error {
	if tx == nil && s.db == nil {
		return errors.New("usage: a transaction or a database is required")
	}
	return s.AdmitResource(ctx, tx, scopeID, key, func(ctx context.Context) (int64, error) {
		return CountResource(ctx, s.txOrDB(tx), scopeID, key)
	})
}

// AdmitSubscription is AdmitResource for one more subscription of sourceID, a source of
// projectID. The lock is the project's, so creates on its sources are checked one at a
// time. Call it with the transaction that inserts the subscription, just before the insert.
func (s *Service) AdmitSubscription(ctx context.Context, tx DBTX, projectID, sourceID string) error {
	if tx == nil && s.db == nil {
		return errors.New("usage: a transaction or a database is required")
	}
	return s.AdmitResource(ctx, tx, projectID, LimitSubscriptionsPerSource, func(ctx context.Context) (int64, error) {
		var n int64
		err := s.txOrDB(tx).QueryRow(ctx, `SELECT COUNT(*) FROM event_subscriptions WHERE source_id = $1`, sourceID).Scan(&n)
		return n, err
	})
}

// MaxDispatchPriority returns the highest dispatch priority the project may use. The
// second result is false when there is no cap.
func (s *Service) MaxDispatchPriority(projectID string) (int, bool) {
	v, ok := s.limits.Lookup(projectID, LimitMaxDispatchPriority)
	return clampInt(v), ok
}

// PipelineStepLimit returns the most steps one pipeline of the project may have. The
// second result is false when there is no cap.
func (s *Service) PipelineStepLimit(projectID string) (int, bool) {
	v, ok := s.limits.Lookup(projectID, LimitPipelineSteps)
	return clampInt(v), ok
}

// LockCreate takes the lock AdmitCreate takes for key, until tx ends, and counts
// nothing. A transaction that creates several rows takes every lock it needs with
// it, in one order, before the first row, so that it never waits for one while it
// holds a row another transaction wants. As in AdmitCreate, a scope with no limit
// on key locks nothing.
func (s *Service) LockCreate(ctx context.Context, tx DBTX, scopeID string, key LimitKey) error {
	if s.mode == ModeDisabled {
		return nil
	}
	if _, limited := s.limits.Lookup(scopeID, key); !limited {
		return nil
	}
	err := s.keepCallerTx(ctx, tx, tx != nil, func() error {
		return s.store.Lock(ctx, s.txOrDB(tx), resourceLockKey(scopeID, key))
	})
	if err != nil {
		return s.checkFailed("lock", err)
	}
	return nil
}
