package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type savePipelineDraftRequest struct {
	// BaseVersion is the version the edit started from.
	BaseVersion int                   `json:"base_version,omitempty" minimum:"1" doc:"The version the edit started from. Absent keeps that of the saved draft, or takes the current version when there is no draft."`
	Definition  updatePipelineRequest `json:"definition" doc:"The fields to change, as in an update of the pipeline. An absent field keeps the value of the current version. It may be incomplete until the draft is published."`
}

type pipelineDraftResponse struct {
	PipelineID     string                `json:"pipeline_id"`
	BaseVersion    int                   `json:"base_version"`
	CurrentVersion int                   `json:"current_version"`
	Definition     updatePipelineRequest `json:"definition"`
	UpdatedBy      string                `json:"updated_by,omitempty"`
	UpdatedAt      time.Time             `json:"updated_at"`
}

type pipelineDraftValidation struct {
	Valid  bool     `json:"valid"`
	Errors []string `json:"errors"`
}

type PipelineDraftInput struct {
	PipelineID string `path:"pipeline_id"`
}

type SavePipelineDraftInput struct {
	PipelineID string `path:"pipeline_id"`
	Body       savePipelineDraftRequest
}

type (
	PipelineDraftOutput         struct{ Body pipelineDraftResponse }
	ValidatePipelineDraftOutput struct{ Body pipelineDraftValidation }
)

func (s *Server) handleGetPipelineDraft(ctx context.Context, input *PipelineDraftInput) (*PipelineDraftOutput, error) {
	wf, draft, req, err := s.loadPipelineDraft(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	return pipelineDraftOutput(wf, draft, req), nil
}

func pipelineDraftOutput(wf *domain.Pipeline, draft *domain.PipelineDraft, req updatePipelineRequest) *PipelineDraftOutput {
	return &PipelineDraftOutput{Body: pipelineDraftResponse{
		PipelineID:     wf.ID,
		BaseVersion:    draft.BaseVersion,
		CurrentVersion: wf.Version,
		Definition:     req,
		UpdatedBy:      draft.UpdatedBy,
		UpdatedAt:      draft.UpdatedAt.UTC(),
	}}
}

// loadPipelineDraft reads the pipeline before its draft: a version published in between makes the draft
// stale, which the publish checks, and never the other way round.
func (s *Server) loadPipelineDraft(ctx context.Context, pipelineID string) (*domain.Pipeline, *domain.PipelineDraft, updatePipelineRequest, error) {
	var req updatePipelineRequest
	wf, err := s.ownedPipeline(ctx, pipelineID)
	if err != nil {
		return nil, nil, req, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, nil, req, err
	}
	draft, err := s.pipelineStore().GetPipelineDraft(ctx, scope, wf.ID)
	if err != nil {
		return nil, nil, req, pipelineWriteError(err, wf.Slug, "failed to get pipeline draft")
	}
	if req, err = readDraftDefinition(draft.Definition); err != nil {
		return nil, nil, req, internalError("failed to read pipeline draft", err)
	}
	return wf, draft, req, nil
}

// oldStepNames are the names that a step of a saved draft may still have.
var oldStepNames = map[string]string{"compensation_job_id": "undo_job_id", "compensation_timeout_secs": "undo_timeout_secs"}

// readDraftDefinition reads the request that a draft holds, with the names of today or with the old ones.
func readDraftDefinition(saved json.RawMessage) (updatePipelineRequest, error) {
	var req updatePipelineRequest
	var old struct {
		Steps []map[string]json.RawMessage `json:"steps"`
	}
	if err := json.Unmarshal(saved, &req); err != nil {
		return req, err
	}
	if err := json.Unmarshal(saved, &old); err != nil {
		return req, err
	}
	for i, step := range old.Steps {
		renamed := map[string]json.RawMessage{}
		for was, is := range oldStepNames {
			if value, ok := step[was]; ok {
				renamed[is] = value
			}
		}
		if len(renamed) == 0 {
			continue
		}
		fields, err := json.Marshal(renamed)
		if err != nil {
			return req, err
		}
		// Only the fields that fields has are set.
		if err := json.Unmarshal(fields, &(*req.Steps)[i]); err != nil {
			return req, err
		}
	}
	return req, nil
}

// handleSavePipelineDraft stores an edit without checking that it can run: a draft may be incomplete.
func (s *Server) handleSavePipelineDraft(ctx context.Context, input *SavePipelineDraftInput) (*PipelineDraftOutput, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requirePipelineEnvironment(ctx, wf.ID); err != nil {
		return nil, err
	}
	req := input.Body
	if req.BaseVersion < 0 || req.BaseVersion > wf.Version {
		return nil, huma.Error400BadRequest(fmt.Sprintf("base_version must be between 1 and the current version %d", wf.Version))
	}
	if req.Definition.Steps != nil {
		if err := s.checkPipelineStepLimit(wf.ProjectID, len(*req.Definition.Steps)); err != nil {
			return nil, err
		}
		if err := s.checkDraftURLs(ctx, *req.Definition.Steps); err != nil {
			return nil, err
		}
	}
	definition, err := json.Marshal(req.Definition)
	if err != nil {
		return nil, internalError("failed to save pipeline draft", err)
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	draft := &domain.PipelineDraft{
		PipelineID: wf.ID, BaseVersion: req.BaseVersion, Definition: definition, UpdatedBy: actorFromContext(ctx),
	}
	if err := s.pipelineStore().SavePipelineDraft(ctx, scope, draft); err != nil {
		return nil, pipelineWriteError(err, wf.Slug, "failed to save pipeline draft")
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineDraftSaved, fieldPipeline, wf.ID, map[string]any{
		fieldName: wf.Name, "base_version": draft.BaseVersion,
	})
	return pipelineDraftOutput(wf, draft, req.Definition), nil
}

// checkDraftURLs refuses an address the server may never call: it is not stored, not even in a draft.
func (s *Server) checkDraftURLs(ctx context.Context, steps []pipelineStepRequest) error {
	for i := range steps {
		if steps[i].EventNotifyURL == "" {
			continue
		}
		if err := s.validateURL(ctx, steps[i].EventNotifyURL); err != nil {
			return huma.Error400BadRequest("invalid event_notify_url for step " + steps[i].StepRef + ": " + err.Error())
		}
	}
	return nil
}

func (s *Server) handleDeletePipelineDraft(ctx context.Context, input *PipelineDraftInput) (*struct{}, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requirePipelineEnvironment(ctx, wf.ID); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.pipelineStore().DeletePipelineDraft(ctx, scope, wf.ID); err != nil {
		return nil, pipelineWriteError(err, wf.Slug, "failed to discard pipeline draft")
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineDraftDiscarded, fieldPipeline, wf.ID, map[string]any{fieldName: wf.Name})
	return noBody[struct{}]()
}

// handleValidatePipelineDraft answers whether a publish would be accepted now, and why not.
func (s *Server) handleValidatePipelineDraft(ctx context.Context, input *PipelineDraftInput) (*ValidatePipelineDraftOutput, error) {
	wf, draft, req, err := s.loadPipelineDraft(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if draft.BaseVersion != wf.Version {
		err = pipelineWriteError(store.ErrPipelineDraftStale, wf.Slug, "")
	} else {
		_, err = s.preparePipelineUpdate(ctx, wf, req)
	}
	if err == nil {
		return &ValidatePipelineDraftOutput{Body: pipelineDraftValidation{Valid: true, Errors: []string{}}}, nil
	}
	refused, ok := errors.AsType[huma.StatusError](err)
	if !ok {
		return nil, err
	}
	switch refused.GetStatus() {
	case http.StatusBadRequest, http.StatusConflict, http.StatusUnprocessableEntity:
		return &ValidatePipelineDraftOutput{Body: pipelineDraftValidation{Errors: []string{refused.Error()}}}, nil
	}
	return nil, err
}

// handlePublishPipelineDraft makes the draft the next version of the pipeline.
func (s *Server) handlePublishPipelineDraft(ctx context.Context, input *PipelineDraftInput) (*UpdatePipelineOutput, error) {
	var req updatePipelineRequest
	state, err := editRow(ctx, s, store.EditedPipeline, input.PipelineID, func(ctx context.Context) (*updatePipelineState, string, error) {
		wf, draft, draftReq, err := s.loadPipelineDraft(ctx, input.PipelineID)
		if err != nil {
			return nil, "", err
		}
		req = draftReq
		state, err := s.publishPipelineDraft(ctx, wf, draft, req)
		if err != nil {
			return nil, wf.ProjectID, err
		}
		return state, wf.ProjectID, nil
	})
	if err != nil {
		return nil, err
	}
	resp, err := s.updatedPipelineResponse(ctx, state, req)
	if err != nil {
		return nil, err
	}
	return &UpdatePipelineOutput{Body: resp}, nil
}

func (s *Server) publishPipelineDraft(
	ctx context.Context, wf *domain.Pipeline, draft *domain.PipelineDraft, req updatePipelineRequest,
) (*updatePipelineState, error) {
	if err := s.requirePipelineEnvironment(ctx, wf.ID); err != nil {
		return nil, err
	}
	// Before the checks below, which compare the draft with the version that replaced its base.
	if draft.BaseVersion != wf.Version {
		return nil, pipelineWriteError(store.ErrPipelineDraftStale, wf.Slug, "")
	}
	state, err := s.preparePipelineUpdate(ctx, wf, req)
	if err != nil {
		return nil, err
	}
	if err := s.pipelineStore().PublishPipelineDraft(ctx, draft, wf, state.candidateSteps); err != nil {
		return nil, pipelineWriteError(err, wf.Slug, "failed to publish pipeline draft")
	}
	return state, nil
}
