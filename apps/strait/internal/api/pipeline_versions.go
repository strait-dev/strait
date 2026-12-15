package api

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type ListPipelineVersionsInput struct {
	PipelineID string `path:"pipelineID"`
	Limit      string `query:"limit"`
	Cursor     string `query:"cursor"`
}

type ListPipelineVersionsOutput struct {
	Body any
}

func (s *Server) handleListPipelineVersions(ctx context.Context, input *ListPipelineVersionsInput) (*ListPipelineVersionsOutput, error) {
	limit, _, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	versions, err := s.pipelineStore().ListPipelineVersionsScoped(ctx, scope, input.PipelineID, limit)
	if err != nil {
		return nil, internalError("failed to list pipeline versions", err)
	}
	return &ListPipelineVersionsOutput{Body: versions}, nil
}

type GetPipelineVersionInput struct {
	PipelineID string `path:"pipelineID"`
	VersionID  string `path:"versionID"`
}

type GetPipelineVersionOutput struct {
	Body any
}

func (s *Server) handleGetPipelineVersion(ctx context.Context, input *GetPipelineVersionInput) (*GetPipelineVersionOutput, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := s.pipelineStore().GetPipelineVersionByVersionIDScoped(ctx, scope, input.PipelineID, input.VersionID)
	if err != nil {
		if errors.Is(err, store.ErrPipelineVersionNotFound) {
			return nil, huma.Error404NotFound("pipeline version not found")
		}
		return nil, internalError("failed to get pipeline version", err)
	}
	return &GetPipelineVersionOutput{Body: version}, nil
}

type ListPipelineVersionStepsInput struct {
	PipelineID string `path:"pipelineID"`
	VersionID  string `path:"versionID"`
}

type ListPipelineVersionStepsOutput struct {
	Body any
}

func (s *Server) handleListPipelineVersionSteps(ctx context.Context, input *ListPipelineVersionStepsInput) (*ListPipelineVersionStepsOutput, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := s.pipelineStore().GetPipelineVersionByVersionIDScoped(ctx, scope, input.PipelineID, input.VersionID)
	if err != nil {
		if errors.Is(err, store.ErrPipelineVersionNotFound) {
			return nil, huma.Error404NotFound("pipeline version not found")
		}
		return nil, internalError("failed to get pipeline version", err)
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, input.PipelineID, version.Version)
	if err != nil {
		return nil, internalError("failed to list pipeline version steps", err)
	}
	if err := s.requireStepsEnvironment(ctx, steps); err != nil {
		return nil, err
	}
	return &ListPipelineVersionStepsOutput{Body: redactedPipelineSteps(steps)}, nil
}

type PipelineVersionDiffInput struct {
	PipelineID    string `path:"pipelineID"`
	FromVersionID string `path:"fromVersionID"`
	ToVersionID   string `path:"toVersionID"`
}

type PipelineVersionDiffOutput struct {
	Body map[string]any
}

func (s *Server) handlePipelineVersionDiff(ctx context.Context, input *PipelineVersionDiffInput) (*PipelineVersionDiffOutput, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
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
	return &PipelineVersionDiffOutput{Body: map[string]any{"from_version_id": input.FromVersionID, "to_version_id": input.ToVersionID, "added_steps": added, "removed_steps": removed}}, nil
}

func (s *Server) diffedVersionSteps(ctx context.Context, scope store.ProjectScope, input *PipelineVersionDiffInput) (fromSteps, toSteps []domain.PipelineStep, err error) {
	fromVersion, err := s.pipelineStore().GetPipelineVersionByVersionIDScoped(ctx, scope, input.PipelineID, input.FromVersionID)
	if err != nil {
		return nil, nil, lookupError(err, store.ErrPipelineVersionNotFound, "from pipeline version not found", "failed to get pipeline version")
	}
	toVersion, err := s.pipelineStore().GetPipelineVersionByVersionIDScoped(ctx, scope, input.PipelineID, input.ToVersionID)
	if err != nil {
		return nil, nil, lookupError(err, store.ErrPipelineVersionNotFound, "to pipeline version not found", "failed to get pipeline version")
	}
	fromSteps, err = s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, input.PipelineID, fromVersion.Version)
	if err != nil {
		return nil, nil, internalError("failed to list from steps", err)
	}
	toSteps, err = s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, input.PipelineID, toVersion.Version)
	if err != nil {
		return nil, nil, internalError("failed to list to steps", err)
	}
	return fromSteps, toSteps, nil
}

func stepRefSet(steps []domain.PipelineStep) map[string]bool {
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

type PipelineVersionImpactInput struct {
	PipelineID string `path:"pipelineID"`
	VersionID  string `path:"versionID"`
}

type PipelineVersionImpactOutput struct {
	Body map[string]any
}

// maxImpactRuns is the most runs a version impact answer looks at.
const maxImpactRuns = 500

func (s *Server) handlePipelineVersionImpact(ctx context.Context, input *PipelineVersionImpactInput) (*PipelineVersionImpactOutput, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := s.pipelineStore().GetPipelineVersionByVersionIDScoped(ctx, scope, input.PipelineID, input.VersionID)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineVersionNotFound, "pipeline version not found", "failed to get pipeline version")
	}
	tenant, err := requestScopeIn(ctx, wf.ProjectID)
	if err != nil {
		return nil, err
	}
	runs, err := s.pipelineRunStore().ListPipelineRunsScoped(ctx, tenant, input.PipelineID, maxImpactRuns, nil)
	if err != nil {
		return nil, internalError("failed to list pipeline runs", err)
	}
	pinned := 0
	for i := range runs {
		run := &runs[i]
		if run.PipelineVersion == version.Version {
			pinned++
		}
	}
	return &PipelineVersionImpactOutput{Body: map[string]any{"version_id": input.VersionID, "matching_runs": pinned, "sampled_runs": len(runs)}}, nil
}
