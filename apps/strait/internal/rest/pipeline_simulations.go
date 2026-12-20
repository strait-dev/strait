package rest

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

const (
	// simulateRateLimit is the simulations of one caller a minute, and suiteRateLimit
	// the test suites.
	simulateRateLimit = 60
	suiteRateLimit    = 30
	// maxInjectedError is the longest error a simulation takes for a step.
	maxInjectedError     = 1024
	defaultShareDuration = 7 * 24 * time.Hour
	simulationResource   = "pipeline_simulation"
)

type simulatePipelineRequest struct {
	Mode             pipelines.SimulationMode `json:"mode,omitempty" enum:"dry_run,sandbox,failure_injection" doc:"dry_run when empty. sandbox is an alias of dry_run"`
	Payload          json.RawMessage          `json:"payload,omitempty"`
	FailureInjection map[string]string        `json:"failure_injection,omitempty" doc:"The steps that fail, each with its error. Only with the mode failure_injection"`
}

// pipelineSimulationBody is a simulation and the version of the pipeline it played.
type pipelineSimulationBody struct {
	pipelines.SimulationResult

	PipelineID     string   `json:"pipeline_id"`
	Version        int      `json:"version"`
	StepCount      int      `json:"step_count"`
	PredictedOrder []string `json:"predicted_order"`
}

type SimulatePipelineInput struct {
	PipelineID string `path:"pipeline_id"`
	Body       simulatePipelineRequest
}

type SimulatePipelineOutput struct {
	Body *pipelineSimulationBody
}

func (s *Server) handleSimulatePipeline(ctx context.Context, input *SimulatePipelineInput) (*SimulatePipelineOutput, error) {
	body, err := s.simulatePipeline(ctx, input)
	if err != nil {
		return nil, err
	}
	return &SimulatePipelineOutput{Body: body}, nil
}

// simulatePipeline plays the live version of the caller's pipeline in memory.
func (s *Server) simulatePipeline(ctx context.Context, input *SimulatePipelineInput) (*pipelineSimulationBody, error) {
	if err := validatePayloadSize(input.Body.Payload); err != nil {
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
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, wf.ID, wf.Version)
	if err != nil {
		return nil, internalError("failed to load pipeline steps", err)
	}
	req, err := simulateRequestOf(&input.Body, wf, steps)
	if err != nil {
		return nil, err
	}
	if req.Typical, err = s.typicalStepTimes(ctx, wf.ProjectID, wf.ID); err != nil {
		return nil, internalError("failed to load step times", err)
	}
	costs, err := s.jobCostEstimates(ctx, scope, steps)
	if err != nil {
		return nil, internalError("failed to estimate step costs", err)
	}
	result, err := pipelines.SimulatePipeline(ctx, steps, req, costs)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	return &pipelineSimulationBody{
		PipelineID: wf.ID, Version: wf.Version, StepCount: len(steps), PredictedOrder: pipelines.PlanOrder(steps), SimulationResult: *result,
	}, nil
}

// simulateRequestOf is what the simulator gets for a caller's request, or a 400 when the request or the
// graph of the pipeline cannot be played.
func simulateRequestOf(body *simulatePipelineRequest, wf *domain.Pipeline, steps []domain.PipelineStep) (*pipelines.SimulateRequest, error) {
	req := &pipelines.SimulateRequest{
		Mode: body.Mode, Payload: body.Payload, FailureInjection: body.FailureInjection,
		MaxParallelSteps: wf.MaxParallelSteps, UndoOnFailure: wf.UndoOnFailure,
	}
	if req.Mode == "" {
		req.Mode = pipelines.SimModeDryRun
	}
	if err := pipelines.ValidateSimulateRequest(req, steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	for ref, message := range req.FailureInjection {
		if utf8.RuneCountInString(message) > maxInjectedError {
			return nil, huma.Error400BadRequest(fmt.Sprintf("the error injected into step %q is longer than %d characters", ref, maxInjectedError))
		}
	}
	if err := pipelines.ValidateDAG(steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	return req, nil
}

// jobCostEstimates is what one run of each job of the steps is expected to cost.
func (s *Server) jobCostEstimates(ctx context.Context, scope store.ProjectScope, steps []domain.PipelineStep) (map[string]int64, error) {
	costs := make(map[string]int64)
	for i := range steps {
		jobID := steps[i].JobID
		if _, ok := costs[jobID]; ok || jobID == "" {
			continue
		}
		estimate, err := s.pipelineStore().GetJobCostEstimateScoped(ctx, scope, jobID)
		if err != nil {
			return nil, err
		}
		if estimate != nil {
			costs[jobID] = estimate.AvgCostMicrousd
		}
	}
	return costs, nil
}

type SavePipelineSimulationInput = SimulatePipelineInput

type PipelineSimulationOutput struct {
	Body *domain.PipelineSimulation
}

func (s *Server) handleSavePipelineSimulation(ctx context.Context, input *SavePipelineSimulationInput) (*PipelineSimulationOutput, error) {
	body, err := s.simulatePipeline(ctx, input)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	result, err := json.Marshal(body.SimulationResult)
	if err != nil {
		return nil, internalError("failed to save simulation", err)
	}
	sim := &domain.PipelineSimulation{
		PipelineID: body.PipelineID, PipelineVersion: body.Version, CreatedBy: actorFromContext(ctx),
		Mode: string(body.Mode), FailureInjection: input.Body.FailureInjection, Result: result,
	}
	if err := s.pipelineStore().CreatePipelineSimulation(ctx, scope, sim); err != nil {
		return nil, lookupError(err, store.ErrPipelineNotFound, "pipeline not found", "failed to save simulation")
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineSimulationSaved, simulationResource, sim.ID, map[string]any{
		fieldPipelineID: sim.PipelineID, "mode": sim.Mode,
	})
	return &PipelineSimulationOutput{Body: sim}, nil
}

type PipelineSimulationInput struct {
	PipelineID   string `path:"pipeline_id"`
	SimulationID string `path:"pipeline_simulation_id"`
}

// simulationScope is the project of a route under the caller's pipeline.
func (s *Server) simulationScope(ctx context.Context, pipelineID string) (store.ProjectScope, error) {
	wf, err := s.ownedPipeline(ctx, pipelineID)
	if err != nil {
		return store.ProjectScope{}, err
	}
	return requestProjectScope(wf.ProjectID)
}

func simulationError(err error, failed string) error {
	return lookupError(err, store.ErrPipelineSimulationNotFound, "simulation not found", failed)
}

func (s *Server) handleGetPipelineSimulation(ctx context.Context, input *PipelineSimulationInput) (*PipelineSimulationOutput, error) {
	scope, err := s.simulationScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	sim, err := s.pipelineStore().GetPipelineSimulationScoped(ctx, scope, input.PipelineID, input.SimulationID)
	if err != nil {
		return nil, simulationError(err, "failed to get simulation")
	}
	return savedSimulation(sim)
}

// savedSimulation answers a saved simulation with the names of today, whatever names it was saved with.
func savedSimulation(sim *domain.PipelineSimulation) (*PipelineSimulationOutput, error) {
	result, err := pipelines.ReadSimulation(sim.Result)
	if err == nil {
		sim.Result, err = json.Marshal(result)
	}
	if err != nil {
		return nil, internalError("failed to read simulation", err)
	}
	return &PipelineSimulationOutput{Body: sim}, nil
}

type SharePipelineSimulationInput struct {
	PipelineID   string `path:"pipeline_id"`
	SimulationID string `path:"pipeline_simulation_id"`
	Body         struct {
		ExpiresInSecs int `json:"expires_in_secs,omitempty" validate:"omitempty,min=60,max=2592000" doc:"How long the share works, 7 days when empty. It never outlives the simulation"`
	}
}

type SharePipelineSimulationOutput struct {
	Body struct {
		Token     string    `json:"token" doc:"Shown once. It works for signed-in callers of the project that may read pipelines"`
		ExpiresAt time.Time `json:"expires_at"`
	}
}

func (s *Server) handleSharePipelineSimulation(ctx context.Context, input *SharePipelineSimulationInput) (*SharePipelineSimulationOutput, error) {
	scope, err := s.simulationScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	ttl := defaultShareDuration
	if input.Body.ExpiresInSecs != 0 {
		ttl = time.Duration(input.Body.ExpiresInSecs) * time.Second
	}
	if ttl < time.Minute || ttl > domain.PipelineSimulationRetention {
		return nil, huma.Error400BadRequest("expires_in_secs must be from 60 to 2592000")
	}
	token := rand.Text() + rand.Text()
	expiresAt, err := s.pipelineStore().SharePipelineSimulation(ctx, scope, input.PipelineID, input.SimulationID, shareTokenHash(token), ttl)
	if err != nil {
		return nil, simulationError(err, "failed to share simulation")
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineSimulationShared, simulationResource, input.SimulationID, map[string]any{
		fieldPipelineID: input.PipelineID, fieldExpiresAt: expiresAt,
	})
	output := &SharePipelineSimulationOutput{}
	output.Body.Token, output.Body.ExpiresAt = token, expiresAt
	return output, nil
}

// shareTokenHash is what the store keeps of a share's token. The token is random and
// longer than 128 bits, so a plain hash cannot be reversed.
func shareTokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (s *Server) handleRevokePipelineSimulationShare(ctx context.Context, input *PipelineSimulationInput) (*PipelineSimulationOutput, error) {
	scope, err := s.simulationScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.pipelineStore().RevokePipelineSimulationShare(ctx, scope, input.PipelineID, input.SimulationID); err != nil {
		return nil, simulationError(err, "failed to revoke share")
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineSimulationShareRevoked, simulationResource, input.SimulationID, map[string]any{
		fieldPipelineID: input.PipelineID,
	})
	sim, err := s.pipelineStore().GetPipelineSimulationScoped(ctx, scope, input.PipelineID, input.SimulationID)
	if err != nil {
		return nil, simulationError(err, "failed to read simulation")
	}
	return savedSimulation(sim)
}

// GetSharedPipelineSimulationInput carries the token in the body: request logs and
// proxies keep paths.
type GetSharedPipelineSimulationInput struct {
	Body struct {
		Token string `json:"token" validate:"required,max=128"`
	}
}

type sharedPipelineSimulation struct {
	pipelines.SharedSimulation

	PipelineID      string    `json:"pipeline_id"`
	PipelineVersion int       `json:"pipeline_version"`
	CreatedAt       time.Time `json:"created_at"`
	ExpiresAt       time.Time `json:"expires_at" doc:"When the share ends"`
}

type GetSharedPipelineSimulationOutput struct {
	Body *sharedPipelineSimulation
}

// handleGetSharedPipelineSimulation answers a caller of the project the share belongs
// to. Any other caller gets the answer of a token that does not exist.
func (s *Server) handleGetSharedPipelineSimulation(ctx context.Context, input *GetSharedPipelineSimulationInput) (*GetSharedPipelineSimulationOutput, error) {
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	sim, err := s.pipelineStore().GetSharedPipelineSimulation(ctx, scope, shareTokenHash(input.Body.Token))
	if err != nil {
		return nil, simulationError(err, "failed to get shared simulation")
	}
	if requireProjectMatch(ctx, sim.ProjectID) != nil || sim.ShareExpiresAt == nil {
		return nil, huma.Error404NotFound("simulation not found")
	}
	if err := s.startTargets().CheckPipelineRead(ctx, accessActor(ctx), sim.PipelineID); err != nil {
		return nil, startEnvironmentError(err, "simulation not found")
	}
	result, err := pipelines.ReadSimulation(sim.Result)
	if err != nil {
		return nil, internalError("failed to read shared simulation", err)
	}
	return &GetSharedPipelineSimulationOutput{Body: &sharedPipelineSimulation{
		PipelineID: sim.PipelineID, PipelineVersion: sim.PipelineVersion, CreatedAt: sim.CreatedAt, ExpiresAt: *sim.ShareExpiresAt,
		SharedSimulation: result.Shared(),
	}}, nil
}
