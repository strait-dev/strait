package worker

import (
	"context"
	"time"

	"strait/internal/domain"
	orcstore "strait/internal/store"
)

// testProjectID is the project of the runs the unit tests build.
const testProjectID = "01890000-0000-7000-8000-0000000000aa"

// testScope is the scope of testProjectID.
func testScope() orcstore.ProjectScope {
	scope, err := orcstore.NewProjectScope(testProjectID)
	if err != nil {
		panic(err)
	}
	return scope
}

// The scoped reads of the mock stores answer from the same fields as the reads by id: a mock holds no
// other project's rows, so the scope picks nothing.

func (m *mockExecutorStore) GetJobScoped(ctx context.Context, _ orcstore.TenantScope, id string) (*domain.Job, error) {
	return m.GetJob(ctx, id)
}

func (m *mockExecutorStore) GetJobAtVersionScoped(ctx context.Context, _ orcstore.ProjectScope, jobID string, version int) (*domain.Job, error) {
	return m.GetJobAtVersion(ctx, jobID, version)
}

func (m *mockExecutorStore) GetWorkflowStepRunScoped(ctx context.Context, _ orcstore.ProjectScope, id string) (*domain.WorkflowStepRun, error) {
	return m.GetWorkflowStepRun(ctx, id)
}

func (m *mockExecutorStore) GetWorkflowRunScoped(ctx context.Context, _ orcstore.ProjectScope, id string) (*domain.WorkflowRun, error) {
	return m.GetWorkflowRun(ctx, id)
}

func (m *mockExecutorStore) ListStepsByWorkflowVersionScoped(ctx context.Context, _ orcstore.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error) {
	return m.ListStepsByWorkflowVersion(ctx, workflowID, version)
}

func (m *mockExecutorStore) GetJobHealthStatsScoped(ctx context.Context, _ orcstore.ProjectScope, jobID string, since time.Time) (*orcstore.JobHealthStats, error) {
	return m.GetJobHealthStats(ctx, jobID, since)
}

func (m *mockExecutorStore) GetLatestCheckpointScoped(ctx context.Context, _ orcstore.ProjectScope, runID string) (*domain.RunCheckpoint, error) {
	return m.GetLatestCheckpoint(ctx, runID)
}

func (c chainRuns) GetJobScoped(ctx context.Context, _ orcstore.TenantScope, id string) (*domain.Job, error) {
	return c.GetJob(ctx, id)
}

func (c chainRuns) GetJobAtVersionScoped(ctx context.Context, _ orcstore.ProjectScope, jobID string, version int) (*domain.Job, error) {
	return c.GetJobAtVersion(ctx, jobID, version)
}
