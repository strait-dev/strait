package api

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type ListWorkflowVersionsInput struct {
	WorkflowID string `path:"workflowID"`
	Limit      string `query:"limit"`
	Cursor     string `query:"cursor"`
}

type ListWorkflowVersionsOutput struct {
	Body any
}

func (s *Server) handleListWorkflowVersions(ctx context.Context, input *ListWorkflowVersionsInput) (*ListWorkflowVersionsOutput, error) {
	limit, _, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	wf, err := s.ownedWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	versions, err := s.workflowStore().ListWorkflowVersionsScoped(ctx, scope, input.WorkflowID, limit)
	if err != nil {
		return nil, internalError("failed to list workflow versions", err)
	}
	return &ListWorkflowVersionsOutput{Body: versions}, nil
}

type GetWorkflowVersionInput struct {
	WorkflowID string `path:"workflowID"`
	VersionID  string `path:"versionID"`
}

type GetWorkflowVersionOutput struct {
	Body any
}

func (s *Server) handleGetWorkflowVersion(ctx context.Context, input *GetWorkflowVersionInput) (*GetWorkflowVersionOutput, error) {
	wf, err := s.ownedWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := s.workflowStore().GetWorkflowVersionByVersionIDScoped(ctx, scope, input.WorkflowID, input.VersionID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowVersionNotFound) {
			return nil, huma.Error404NotFound("workflow version not found")
		}
		return nil, internalError("failed to get workflow version", err)
	}
	return &GetWorkflowVersionOutput{Body: version}, nil
}

type ListWorkflowVersionStepsInput struct {
	WorkflowID string `path:"workflowID"`
	VersionID  string `path:"versionID"`
}

type ListWorkflowVersionStepsOutput struct {
	Body any
}

func (s *Server) handleListWorkflowVersionSteps(ctx context.Context, input *ListWorkflowVersionStepsInput) (*ListWorkflowVersionStepsOutput, error) {
	wf, err := s.ownedWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := s.workflowStore().GetWorkflowVersionByVersionIDScoped(ctx, scope, input.WorkflowID, input.VersionID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowVersionNotFound) {
			return nil, huma.Error404NotFound("workflow version not found")
		}
		return nil, internalError("failed to get workflow version", err)
	}
	steps, err := s.workflowStore().ListStepsByWorkflowVersionScoped(ctx, scope, input.WorkflowID, version.Version)
	if err != nil {
		return nil, internalError("failed to list workflow version steps", err)
	}
	if err := s.requireStepsEnvironment(ctx, steps); err != nil {
		return nil, err
	}
	return &ListWorkflowVersionStepsOutput{Body: redactedWorkflowSteps(steps)}, nil
}

type WorkflowVersionDiffInput struct {
	WorkflowID    string `path:"workflowID"`
	FromVersionID string `path:"fromVersionID"`
	ToVersionID   string `path:"toVersionID"`
}

type WorkflowVersionDiffOutput struct {
	Body map[string]any
}

func (s *Server) handleWorkflowVersionDiff(ctx context.Context, input *WorkflowVersionDiffInput) (*WorkflowVersionDiffOutput, error) {
	wf, err := s.ownedWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	fromSteps, toSteps, err := s.diffedVersionSteps(ctx, scope, input)
	if err != nil {
		return nil, err
	}
	if err := s.requireStepsEnvironment(ctx, fromSteps); err != nil {
		return nil, err
	}
	if err := s.requireStepsEnvironment(ctx, toSteps); err != nil {
		return nil, err
	}
	fromRefs, toRefs := stepRefSet(fromSteps), stepRefSet(toSteps)
	added, removed := refsMissingFrom(toRefs, fromRefs), refsMissingFrom(fromRefs, toRefs)
	return &WorkflowVersionDiffOutput{Body: map[string]any{"from_version_id": input.FromVersionID, "to_version_id": input.ToVersionID, "added_steps": added, "removed_steps": removed}}, nil
}

func (s *Server) diffedVersionSteps(ctx context.Context, scope store.ProjectScope, input *WorkflowVersionDiffInput) (fromSteps, toSteps []domain.WorkflowStep, err error) {
	fromVersion, err := s.workflowStore().GetWorkflowVersionByVersionIDScoped(ctx, scope, input.WorkflowID, input.FromVersionID)
	if err != nil {
		return nil, nil, lookupError(err, store.ErrWorkflowVersionNotFound, "from workflow version not found", "failed to get workflow version")
	}
	toVersion, err := s.workflowStore().GetWorkflowVersionByVersionIDScoped(ctx, scope, input.WorkflowID, input.ToVersionID)
	if err != nil {
		return nil, nil, lookupError(err, store.ErrWorkflowVersionNotFound, "to workflow version not found", "failed to get workflow version")
	}
	fromSteps, err = s.workflowStore().ListStepsByWorkflowVersionScoped(ctx, scope, input.WorkflowID, fromVersion.Version)
	if err != nil {
		return nil, nil, internalError("failed to list from steps", err)
	}
	toSteps, err = s.workflowStore().ListStepsByWorkflowVersionScoped(ctx, scope, input.WorkflowID, toVersion.Version)
	if err != nil {
		return nil, nil, internalError("failed to list to steps", err)
	}
	return fromSteps, toSteps, nil
}

func stepRefSet(steps []domain.WorkflowStep) map[string]bool {
	refs := make(map[string]bool, len(steps))
	for i := range steps {
		refs[steps[i].StepRef] = true
	}
	return refs
}

func refsMissingFrom(refs, other map[string]bool) []string {
	missing := []string{}
	for ref := range refs {
		if !other[ref] {
			missing = append(missing, ref)
		}
	}
	return missing
}

type WorkflowVersionImpactInput struct {
	WorkflowID string `path:"workflowID"`
	VersionID  string `path:"versionID"`
}

type WorkflowVersionImpactOutput struct {
	Body map[string]any
}

// maxImpactRuns is the most runs a version impact answer looks at.
const maxImpactRuns = 500

func (s *Server) handleWorkflowVersionImpact(ctx context.Context, input *WorkflowVersionImpactInput) (*WorkflowVersionImpactOutput, error) {
	wf, err := s.ownedWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := s.workflowStore().GetWorkflowVersionByVersionIDScoped(ctx, scope, input.WorkflowID, input.VersionID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowVersionNotFound, "workflow version not found", "failed to get workflow version")
	}
	tenant, err := requestScopeIn(ctx, wf.ProjectID)
	if err != nil {
		return nil, err
	}
	runs, err := s.workflowRunStore().ListWorkflowRunsScoped(ctx, tenant, input.WorkflowID, maxImpactRuns, nil)
	if err != nil {
		return nil, internalError("failed to list workflow runs", err)
	}
	pinned := 0
	for i := range runs {
		run := &runs[i]
		if run.WorkflowVersion == version.Version {
			pinned++
		}
	}
	return &WorkflowVersionImpactOutput{Body: map[string]any{"version_id": input.VersionID, "matching_runs": pinned, "sampled_runs": len(runs)}}, nil
}
