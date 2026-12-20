package rest

import (
	"context"
	"slices"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
)

// A dead letter that the caps or the age limit of the dead letter queue masked is
// hidden: a route that names it answers as for a run that does not exist. The
// dead letter lists still show it, and an unmask brings it back, both for a caller
// with dead-letters:replay; a purge deletes it for a caller with dead-letters:purge.
// TestHiddenRunIsNotFound walks every route for this.

// hideStepValues takes the output and the error out of the steps whose job run is hidden. A step keeps its
// own copy of both, because the pipeline goes on with them. Only a step with such a copy costs a read.
func (s *Server) hideStepValues(ctx context.Context, projectID string, stepRuns []domain.PipelineStepRun) error {
	var ids []string
	for i := range stepRuns {
		sr := &stepRuns[i]
		if sr.JobRunID != "" && sr.Status != domain.StepCompleted && (len(sr.Output) > 0 || sr.OutputRef != nil || sr.Error != "") {
			ids = append(ids, sr.JobRunID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	hidden, err := s.hiddenRunIDs(ctx, projectID, ids...)
	if err != nil {
		return err
	}
	for i := range stepRuns {
		if sr := &stepRuns[i]; slices.Contains(hidden, sr.JobRunID) {
			sr.Output, sr.OutputRef, sr.Error = nil, nil, ""
		}
	}
	return nil
}

func (s *Server) hiddenRunIDs(ctx context.Context, projectID string, ids ...string) ([]string, error) {
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	hidden, err := s.runStore().ListHiddenRunIDs(ctx, scope, ids)
	if err != nil {
		return nil, internalError("failed to get run", err)
	}
	return hidden, nil
}

// maskedFilterFor narrows the masked filter of a dead letter list to what the
// caller may see: the hidden runs only with dead-letters:replay.
func (s *Server) maskedFilterFor(ctx context.Context, masked *bool) (*bool, error) {
	if s.hasProjectPermission(ctx, domain.PermissionDeadLettersReplay) {
		return masked, nil
	}
	if lo.FromPtr(masked) {
		return nil, huma.Error403Forbidden("missing required scope: " + domain.PermissionDeadLettersReplay)
	}
	return new(false), nil
}
