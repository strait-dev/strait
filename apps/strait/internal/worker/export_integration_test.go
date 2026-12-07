//go:build integration

package worker

import (
	"context"

	"strait/internal/dispatch"
	"strait/internal/domain"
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
