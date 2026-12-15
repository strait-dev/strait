package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
)

type QueueStats struct {
	Queued    int `json:"queued"`
	Running   int `json:"running"`
	Scheduled int `json:"scheduled"`
}

// Ping runs the smallest query there is, to tell whether PostgreSQL answers.
func (q *Queries) Ping(ctx context.Context) error {
	var one int
	if err := q.db.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	return nil
}

// QueuedRunsUpTo counts queued runs and stops at limit, so its cost does not
// grow with the backlog.
func (q *Queries) QueuedRunsUpTo(ctx context.Context, limit int64) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.QueuedRunsUpTo")
	defer span.End()

	// The running runs among the active ones are taken off, so as many more are read. The state is a
	// literal so the partial index on unfinished runs applies.
	//
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	const query = `
		WITH running AS (SELECT count(*) AS runs FROM ` + RunningRunsSQL + `)
		SELECT (SELECT count(*) FROM (
			SELECT 1 FROM runs WHERE index_state = 'active' LIMIT $1 + (SELECT runs FROM running)) active) - running.runs
		FROM running`
	var queued int64
	if err := q.db.QueryRow(ctx, query, limit).Scan(&queued); err != nil {
		return 0, fmt.Errorf("count queued runs: %w", err)
	}
	return queued, nil
}

// QueueStats counts the runs that are queued, running and scheduled.
func (q *Queries) QueueStats(ctx context.Context) (*QueueStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.QueueStats")
	defer span.End()

	return q.queueStats(ctx, "", RunningRunsSQL)
}

// GetQueueStatsScoped is QueueStats for the scope's runs only.
func (q *Queries) GetQueueStatsScoped(ctx context.Context, scope TenantScope) (*QueueStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetQueueStatsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}
	args := sqlArgs{projectID}
	environment := inEnvironment(&args, "r.environment_id", environmentID)
	return q.queueStats(ctx, " AND r.project_id = $1"+environment, runningRunsOf("= $1")+environment, args...)
}

// queueStats counts the unfinished runs r that match the extra conditions. running is the FROM list,
// with its conditions, of the running ones among them. The states are literals so the partial index
// on unfinished runs applies.
func (q *Queries) queueStats(ctx context.Context, conditions, running string, args ...any) (*QueueStats, error) {
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `
		SELECT unfinished.active - running.runs AS queued, running.runs, unfinished.scheduled
		FROM (
			SELECT count(*) FILTER (WHERE r.index_state = 'active') AS active,
			       count(*) FILTER (WHERE r.index_state = 'scheduled') AS scheduled
			FROM runs r
			WHERE r.index_state IN ('active', 'scheduled')` + conditions + `
		) unfinished
		CROSS JOIN (SELECT count(*) AS runs FROM ` + running + `) running`

	var stats QueueStats
	if err := q.db.QueryRow(ctx, query, args...).Scan(&stats.Queued, &stats.Running, &stats.Scheduled); err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}

	return &stats, nil
}
