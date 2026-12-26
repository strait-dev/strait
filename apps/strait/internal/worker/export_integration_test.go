//go:build integration

package worker

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
)

// EndpointStateKeyForTest exposes the scoped circuit and health key so
// integration tests in package worker_test can read the rows the executor wrote.
var EndpointStateKeyForTest = dispatch.EndpointKey

// ExecuteForTest runs one dequeued run through the full dispatch path on this
// executor without the poll loop, so a test can drive several engine nodes
// against one database deterministically.
func (e *Executor) ExecuteForTest(ctx context.Context, run *domain.JobRun) {
	e.execute(ctx, run)
}

// OpenDispatchValuesForTest opens what a dispatch of run opens: the
// environment's endpoint override, then the headers carrying the job's secrets.
func (e *Executor) OpenDispatchValuesForTest(ctx context.Context, run *domain.JobRun, job *domain.Job) (map[string]string, error) {
	if err := e.applyEnvironmentEndpointOverride(ctx, run, job); err != nil {
		return nil, err
	}
	return e.dispatchHeaders(ctx, job, run)
}

// ResetSecretCacheForTest empties the dispatch secret cache.
func (e *Executor) ResetSecretCacheForTest() {
	e.dispatchSecretsCache = newExecutorMetadataCache(dispatchMetadataCacheTTL, cloneJobSecrets)
}

// SetLoggerForTest replaces the executor's logger.
func (e *Executor) SetLoggerForTest(logger *slog.Logger) { e.logger = logger }

// HealthStatsForTest is the health lookup the dispatch path makes for a job.
func (e *Executor) HealthStatsForTest(ctx context.Context, jobID string) (*store.JobHealthStats, error) {
	return e.getJobHealthStats(ctx, testProjectID, jobID, time.Now())
}

// CompleteForTest finishes a claimed run the way a successful dispatch does,
// under the run's claim, so a test can drive completions without an endpoint.
func (e *Executor) CompleteForTest(ctx context.Context, run *domain.JobRun, job *domain.Job) error {
	ctx = store.WithRunClaim(ctx, run.ID, run.ClaimGeneration)
	return e.completeRunWithWebhook(ctx, run, job, domain.RunStateCompleted, &store.RunFields{
		FinishedAt: store.WriteTime(time.Now()),
		Result:     store.WriteValue(run.Result),
	})
}

// DispatchHTTPForTest makes the HTTP call of a claimed run the way a dispatch
// does: it resolves the inputs, records the call and sends it.
func (e *Executor) DispatchHTTPForTest(ctx context.Context, job *domain.Job, run *domain.JobRun) error {
	_, _, err := e.tracedDispatch(ctx, job, run)
	return err
}

// FailForTest ends the attempt of a claimed run the way a failed dispatch does.
func (e *Executor) FailForTest(ctx context.Context, run *domain.JobRun, job *domain.Job, err error) bool {
	ctx = store.WithRunClaim(ctx, run.ID, run.ClaimGeneration)
	return e.handleFailure(ctx, run, job, defaultExecutionPolicy(job).forRun(run), err, nil)
}

// SystemFailForTest ends a claimed run the way a dispatch that cannot make its call does.
func (e *Executor) SystemFailForTest(ctx context.Context, run *domain.JobRun, reason string) {
	e.handleSystemFailure(store.WithRunClaim(ctx, run.ID, run.ClaimGeneration), run, reason)
}
