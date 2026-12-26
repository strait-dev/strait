package rest

import (
	"context"
	"errors"
	"slices"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// The reads of runs of every kind on the moq-generated APIStoreMock. They answer from the reads of job runs and of
// pipeline runs that a test sets, as the store answers from the one table of both.

func (mock *APIStoreMock) GetRunOfAnyKind(ctx context.Context, scope store.TenantScope, id string, reaches store.RunReachCheck) (*domain.Run, error) {
	row, err := mock.GetRunScoped(ctx, scope, id)
	if err != nil && !errors.Is(err, store.ErrRunNotFound) {
		return nil, err
	}
	if err == nil && row != nil {
		if row.Status.IsDeadLetter() {
			if hidden, err := mock.ListHiddenRunIDs(ctx, scope, []string{id}); err != nil || slices.Contains(hidden, id) {
				return nil, lo.CoalesceOrEmpty(err, store.ErrRunNotFound)
			}
		}
		return callRun(row, mockRunKind(row)), nil
	}
	if mock.GetPipelineRunFunc == nil {
		return nil, store.ErrRunNotFound
	}
	pipelineRun, err := mock.GetPipelineRun(ctx, id)
	if errors.Is(err, store.ErrPipelineRunNotFound) || (err == nil && (pipelineRun == nil || pipelineRun.ProjectID != scope.ProjectID())) {
		return nil, store.ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	run := mockPipelineRun(pipelineRun)
	if environmentID := tenantEnvironmentID(scope); environmentID != "" && run.EnvironmentID != environmentID {
		if run.EnvironmentID != "" {
			return nil, store.ErrRunNotFound
		}
		if ok, err := reaches(ctx, run); err != nil || !ok {
			return nil, lo.CoalesceOrEmpty(err, store.ErrRunNotFound)
		}
	}
	return run, nil
}

func mockRunKind(row *domain.JobRun) domain.RunKind {
	if row.Kind == "" {
		return domain.RunKindJob
	}
	return row.Kind
}

func mockPipelineRun(run *domain.PipelineRun) *domain.Run {
	return &domain.Run{
		ID: run.ID, Kind: domain.RunKindPipeline, ProjectID: run.ProjectID, EnvironmentID: run.EnvironmentID,
		Target: domain.RunTarget{
			Kind: domain.RunKindPipeline, ID: run.PipelineID, Version: run.PipelineVersion, VersionID: run.PipelineVersionID,
		},
		Status: domain.RunStateName(run.Status), FailureReason: run.FailureReason, Error: run.Error,
		ParentRunID: run.ParentPipelineRunID, ReplayOfRunID: run.RetryOfRunID, TriggeredBy: run.TriggeredBy, CreatedBy: run.CreatedBy,
		Tags: run.Tags, Payload: run.Payload, CreatedAt: run.CreatedAt, StartedAt: run.StartedAt, FinishedAt: run.FinishedAt,
		Pipeline: &domain.RunPipeline{
			UndoStatus: run.UndoState, WaitsForUndoOf: run.WaitsForUndoOf, StepOverrides: run.StepOverrides,
			MaxParallelSteps: run.MaxParallelSteps, ParentStepRunID: run.ParentStepRunID,
		},
	}
}

func (mock *APIStoreMock) ListRunsOfAnyKind(ctx context.Context, scope store.TenantScope, filter store.RunFilter) ([]domain.Run, error) {
	if fn, ok := listRunsOverrides.get(mock); ok {
		return fn(ctx, scope, filter)
	}
	var status *domain.RunStateName
	if len(filter.Statuses) == 1 {
		status = &filter.Statuses[0]
	}
	rows, err := mock.ListRunsByProject(ctx, scope.ProjectID(), status, optionalString(filter.MetadataKey), filter.MetadataValue,
		optionalString(filter.TriggeredBy), optionalString(filter.BatchID), filter.PayloadContains,
		lo.EmptyableToPtr(filter.DispatchMode), lo.EmptyableToPtr(filter.FailureReason), filter.Limit, filter.Cursor)
	return lo.Map(rows, func(row domain.JobRun, _ int) domain.Run { return *callRun(&row, mockRunKind(&row)) }), err
}

var listRunsOverrides mockKeyed[func(context.Context, store.TenantScope, store.RunFilter) ([]domain.Run, error)]

// SetListRunsFunc answers the list of runs of every kind.
func (mock *APIStoreMock) SetListRunsFunc(fn func(context.Context, store.TenantScope, store.RunFilter) ([]domain.Run, error)) {
	listRunsOverrides.set(mock, fn)
}

// GetRunKinds says that every run is one of a job.
func (mock *APIStoreMock) GetRunKinds(_ context.Context, _ store.TenantScope, ids []string) (map[string]domain.RunKind, error) {
	return lo.SliceToMap(ids, func(id string) (string, domain.RunKind) { return id, domain.RunKindJob }), nil
}

func (mock *APIStoreMock) IsWorkflowRun(context.Context, store.TenantScope, string) (bool, error) {
	return false, nil
}
