//go:build integration

package worker

import (
	"context"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
)

// EndpointStateKeyForTest exposes the project-scoped circuit and health key so
// integration tests in package worker_test can read the rows the executor wrote.
var EndpointStateKeyForTest = dispatch.EndpointKey

// ExecuteForTest runs one dequeued run through the full dispatch path on this
// executor without the poll loop, so a test can drive several engine nodes
// against one database deterministically.
func (e *Executor) ExecuteForTest(ctx context.Context, run *domain.JobRun) {
	e.execute(ctx, run)
}

// HealthStatsForTest is the health lookup the dispatch path makes for a job.
func (e *Executor) HealthStatsForTest(ctx context.Context, jobID string) (*store.JobHealthStats, error) {
	return e.getJobHealthStats(ctx, jobID, time.Now())
}
