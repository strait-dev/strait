package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/pipelines"
	"strait/internal/store"
)

const (
	suiteFormatJSON  = "json"
	suiteFormatJUnit = "junit"
)

type RunPipelineTestSuiteInput struct {
	Filter string `query:"filter" doc:"Runs only the tests whose name contains this text"`
	Format string `query:"format" enum:"json,junit" doc:"junit answers with JUnit XML in place of JSON"`
	Body   pipelines.TestSuite
}

type RunPipelineTestSuiteOutput struct {
	Body *pipelines.SuiteResult
}

// handleRunPipelineTestSuite plays the tests in memory against the live versions of the
// caller's pipelines. It stores nothing and calls nothing.
func (s *Server) handleRunPipelineTestSuite(ctx context.Context, input *RunPipelineTestSuiteInput) (*RunPipelineTestSuiteOutput, error) {
	if input.Format != "" && input.Format != suiteFormatJUnit && input.Format != suiteFormatJSON {
		return nil, huma.Error400BadRequest("format must be json or junit")
	}
	suite := input.Body
	if err := suite.Validate(); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if suite.Tests = pipelines.FilterTests(suite.Tests, input.Filter); len(suite.Tests) == 0 {
		return nil, huma.Error400BadRequest(fmt.Sprintf("no test matches %q", input.Filter))
	}
	result, err := pipelines.RunTestSuite(ctx, &suite, s.loadSuitePipeline)
	if err != nil {
		return nil, internalError("failed to run test suite", err)
	}
	if input.Format != suiteFormatJUnit {
		return &RunPipelineTestSuiteOutput{Body: result}, nil
	}
	report, err := result.JUnit()
	if err != nil {
		return nil, internalError("failed to write JUnit report", err)
	}
	w := responseWriterFromContext(ctx)
	if w == nil {
		return nil, huma.Error500InternalServerError("internal error")
	}
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(report)
	return nil, nil //nolint:nilnil // the report is already written
}

// loadSuitePipeline finds a pipeline the caller may read. One outside the environment
// of an environment-bound key is answered as a missing one.
func (s *Server) loadSuitePipeline(ctx context.Context, slug string) (pipelines.SuitePipeline, error) {
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return pipelines.SuitePipeline{}, err
	}
	wf, err := s.pipelineStore().GetPipelineBySlug(ctx, scope.ProjectID(), slug)
	if err != nil {
		return pipelines.SuitePipeline{}, err
	}
	if wf == nil || requireProjectMatch(ctx, wf.ProjectID) != nil {
		return pipelines.SuitePipeline{}, store.ErrPipelineNotFound
	}
	if err := s.startTargets().CheckPipelineRead(ctx, accessActor(ctx), wf.ID); err != nil {
		if errors.Is(err, access.ErrForbidden) {
			return pipelines.SuitePipeline{}, store.ErrPipelineNotFound
		}
		return pipelines.SuitePipeline{}, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, wf.ID, wf.Version)
	if err != nil {
		return pipelines.SuitePipeline{}, err
	}
	return pipelines.SuitePipeline{Pipeline: wf, Steps: steps}, nil
}
