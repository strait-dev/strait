package rest

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type ListPipelineVersionsInput struct {
	PipelineID string `path:"pipeline_id"`
	Limit      string `query:"limit"`
	Cursor     string `query:"cursor"`
}

type ListPipelineVersionsOutput struct{ Body Page[PipelineVersion] }

func (s *Server) handleListPipelineVersions(ctx context.Context, input *ListPipelineVersionsInput) (*ListPipelineVersionsOutput, error) {
	limit, offset, err := parseOffsetPagination(input.Limit, input.Cursor)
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
	versions, err := s.pipelineStore().ListPipelineVersionsScoped(ctx, scope, input.PipelineID, offset+limit+1)
	if err != nil {
		return nil, internalError("failed to list pipeline versions", err)
	}
	return &ListPipelineVersionsOutput{Body: offsetPage(answersOf(versions[min(offset, len(versions)):], newPipelineVersion), limit, offset)}, nil
}

type GetPipelineVersionInput struct {
	PipelineID string `path:"pipeline_id"`
	VersionID  string `path:"pipeline_version_id"`
}

type GetPipelineVersionOutput struct{ Body PipelineVersionDetail }

// PipelineVersionDetail is one published definition of a pipeline with its steps.
type PipelineVersionDetail struct {
	*PipelineVersion

	Steps []PipelineStep `json:"steps"`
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
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, input.PipelineID, version.Version)
	if err != nil {
		return nil, internalError("failed to list pipeline version steps", err)
	}
	if err := s.requireStepsEnvironment(ctx, steps); err != nil {
		return nil, err
	}
	return &GetPipelineVersionOutput{Body: PipelineVersionDetail{PipelineVersion: newPipelineVersion(version), Steps: newPipelineSteps(steps)}}, nil
}

type PipelineVersionDiffInput struct {
	PipelineID    string `path:"pipeline_id"`
	FromVersionID string `query:"from_version_id" required:"true" validate:"required"`
	ToVersionID   string `query:"to_version_id" required:"true" validate:"required"`
}

// pipelineVersionDiff names the steps that only one of two versions has.
type pipelineVersionDiff struct {
	FromVersionID string   `json:"from_version_id"`
	ToVersionID   string   `json:"to_version_id"`
	AddedSteps    []string `json:"added_steps"`
	RemovedSteps  []string `json:"removed_steps"`
}

type PipelineVersionDiffOutput struct {
	Body pipelineVersionDiff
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
	return &PipelineVersionDiffOutput{Body: pipelineVersionDiff{FromVersionID: input.FromVersionID, ToVersionID: input.ToVersionID, AddedSteps: added, RemovedSteps: removed}}, nil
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
