package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerPipelines(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/pipelines"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/pipelines/{pipeline_id}", Guards: []Guard{{"requirePipelineReach", s.requirePipelineReach}}})

	Add(t, Op[GetPipelinePolicyInput, GetPipelinePolicyOutput]{
		ID: "get-pipeline-settings", Method: http.MethodGet, Path: "/v2/settings/pipelines",
		Summary: "Get pipeline policy", Tag: "Pipeline Policies",
		Description: "Returns the pipeline execution policy for a project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetPipelinePolicy,
	})

	Add(t, Op[UpsertPipelinePolicyInput, UpsertPipelinePolicyOutput]{
		ID: "update-pipeline-settings", Method: http.MethodPatch, Path: "/v2/settings/pipelines",
		Summary: "Create or update pipeline policy", Tag: "Pipeline Policies",
		Description: "Creates or updates the pipeline execution policy for a project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleUpsertPipelinePolicy,
	})

	Add(t, Op[CreatePipelineInput, CreatePipelineOutput]{
		ID: "create-pipeline", Method: http.MethodPost, Path: "/v2/pipelines",
		Summary: "Create a pipeline", Tag: tagPipelines,
		Description: "Creates a new pipeline with step definitions and trigger configuration.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreatePipeline,
	})

	Add(t, Op[ListPipelinesInput, ListPipelinesOutput]{
		ID: "list-pipelines", Method: http.MethodGet, Path: "/v2/pipelines",
		Summary: "List pipelines", Tag: tagPipelines,
		Description: "Returns a paginated list of pipelines in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListPipelines,
	})

	Add(t, Op[GetPipelineInput, GetPipelineOutput]{
		ID: "get-pipeline", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}",
		Summary: "Get a pipeline", Tag: tagPipelines,
		Description: "Returns details of a specific pipeline including its step definitions.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetPipeline,
	})

	Add(t, Op[UpdatePipelineInput, UpdatePipelineOutput]{
		ID: "update-pipeline", Method: http.MethodPatch, Path: "/v2/pipelines/{pipeline_id}",
		Summary: "Update a pipeline", Tag: tagPipelines,
		Description: "Updates an existing pipeline's configuration and step definitions. Set breaking_change to true to acknowledge a breaking update; an audit event is emitted when active runs exist on the previous version.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdatePipeline,
	})

	Add(t, Op[DeletePipelineInput, struct{}]{
		ID: "delete-pipeline", Method: http.MethodDelete, Path: "/v2/pipelines/{pipeline_id}",
		Summary: "Delete a pipeline", Tag: tagPipelines,
		Description: "Permanently deletes a pipeline and all its associated runs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleDeletePipeline,
	})

	Add(t, Op[DryRunPipelineInput, DryRunPipelineOutput]{
		ID: "dry-run-pipeline", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/dry-run",
		Summary: "Dry-run a pipeline", Tag: tagPipelines,
		Description: "Validates a pipeline execution without creating actual runs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleDryRunPipeline,
	})

	Add(t, Op[PipelinePlanInput, PipelinePlanOutput]{
		ID: "plan-pipeline", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/plan",
		Summary: "Plan a pipeline execution", Tag: tagPipelines,
		Description: "Generates an execution plan showing which steps will run and in what order.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handlePipelinePlan,
	})

	Add(t, Op[SimulatePipelineInput, SimulatePipelineOutput]{
		ID: "simulate-pipeline", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/simulate",
		Summary: "Simulate a pipeline execution", Tag: tagPipelines,
		Description: "Plays a run of the pipeline in memory, with the rules of the engine: limits, conditions, failure policies and the undo. Nothing is stored or called. The mode failure_injection makes the named steps fail.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead), Limit: PerMinute(simulateRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleSimulatePipeline,
	})

	Add(t, Op[SavePipelineSimulationInput, PipelineSimulationOutput]{
		ID: "create-pipeline-simulation", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/simulations",
		Summary: "Save a pipeline simulation", Tag: tagPipelines,
		Description: "Simulates the pipeline and keeps the result for 30 days. The payload is not kept.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite), Idempotent: true, Limit: PerMinute(simulateRateLimit),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleSavePipelineSimulation,
	})

	Add(t, Op[PipelineSimulationInput, PipelineSimulationOutput]{
		ID: "get-pipeline-simulation", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}/simulations/{pipeline_simulation_id}",
		Summary: "Get a saved pipeline simulation", Tag: tagPipelines,
		Description: "Returns a simulation saved in the last 30 days.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetPipelineSimulation,
	})

	Add(t, Op[SharePipelineSimulationInput, SharePipelineSimulationOutput]{
		ID: "share-pipeline-simulation", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/simulations/{pipeline_simulation_id}/share",
		Summary: "Share a pipeline simulation", Tag: tagPipelines,
		Description: "Returns a token that shows the simulation to signed-in callers of the project who may read pipelines. The token is shown once and replaces the one before it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite), Limit: PerMinute(simulateRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: s.handleSharePipelineSimulation,
	})

	Add(t, Op[PipelineSimulationInput, PipelineSimulationOutput]{
		ID: "unshare-pipeline-simulation", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/simulations/{pipeline_simulation_id}/unshare",
		Summary: "Stop sharing a pipeline simulation", Tag: tagPipelines,
		Description: "Ends the share at once. The saved simulation stays.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleRevokePipelineSimulationShare,
	})

	Add(t, Op[PipelineGraphInput, PipelineGraphOutput]{
		ID: "get-pipeline-graph", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}/graph",
		Summary: "Get pipeline graph", Tag: tagPipelines,
		Description: "Returns the DAG representation of the pipeline's step dependencies.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handlePipelineGraph,
	})

	Add(t, Op[TriggerPipelineInput, TriggerPipelineOutput]{
		ID: "trigger-pipeline", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/trigger",
		Summary: "Trigger a pipeline", Tag: tagPipelines,
		Description: "Triggers a new execution of the pipeline. An API key scoped to one environment gets 404 unless every job the pipeline can run is in that environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesTrigger), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleTriggerPipeline,
	})

	Add(t, Op[ClonePipelineInput, ClonePipelineOutput]{
		ID: "clone-pipeline", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/clone",
		Summary: "Clone a pipeline", Tag: tagPipelines,
		Description: "Creates a copy of an existing pipeline with a new name.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleClonePipeline,
	})

	Add(t, Op[ListPipelineVersionsInput, ListPipelineVersionsOutput]{
		ID: "list-pipeline-versions", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}/versions",
		Summary: "List pipeline versions", Tag: tagPipelines,
		Description: "Returns all versions of a pipeline definition.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListPipelineVersions,
	})

	Add(t, Op[PipelineDraftInput, PipelineDraftOutput]{
		ID: "get-pipeline-draft", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}/draft",
		Summary: "Get the draft of a pipeline", Tag: tagPipelines,
		Description: "Returns the edit of a pipeline that is not yet a version. Runs never read it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetPipelineDraft,
	})

	Add(t, Op[SavePipelineDraftInput, PipelineDraftOutput]{
		ID: "save-pipeline-draft", Method: http.MethodPut, Path: "/v2/pipelines/{pipeline_id}/draft",
		Summary: "Save the draft of a pipeline", Tag: tagPipelines,
		Description: "Replaces the draft. It may be incomplete: the checks of a definition come when it is published, and no version is made before that.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleSavePipelineDraft,
	})

	Add(t, Op[PipelineDraftInput, struct{}]{
		ID: "delete-pipeline-draft", Method: http.MethodDelete, Path: "/v2/pipelines/{pipeline_id}/draft",
		Summary: "Discard the draft of a pipeline", Tag: tagPipelines,
		Description: "Removes the draft. The current version stays as it is.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleDeletePipelineDraft,
	})

	Add(t, Op[PipelineDraftInput, ValidatePipelineDraftOutput]{
		ID: "validate-pipeline-draft", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/draft/validate",
		Summary: "Validate the draft of a pipeline", Tag: tagPipelines,
		Description: "Runs the checks of a publish and answers what it would refuse. Nothing is changed.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleValidatePipelineDraft,
	})

	Add(t, Op[PipelineDraftInput, UpdatePipelineOutput]{
		ID: "publish-pipeline-draft", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/draft/publish",
		Summary: "Publish the draft of a pipeline", Tag: tagPipelines,
		Description: "Makes the draft the next version of the pipeline and removes it, in one step. Answers 409 when the pipeline has a newer version than the one the draft was made from, or when the draft was changed or published meanwhile.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handlePublishPipelineDraft,
	})

	Add(t, Op[GetPipelineVersionInput, GetPipelineVersionOutput]{
		ID: "get-pipeline-version", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}/versions/{pipeline_version_id}",
		Summary: "Get a pipeline version", Tag: tagPipelines,
		Description: "Returns details of a specific pipeline version.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetPipelineVersion,
	})

	Add(t, Op[PipelineVersionDiffInput, PipelineVersionDiffOutput]{
		ID: "diff-pipeline-versions", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}/diff",
		Summary: "Diff pipeline versions", Tag: tagPipelines,
		Description: "Returns the differences between two pipeline versions.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handlePipelineVersionDiff,
	})

	Add(t, Op[GetActiveVersionsInput, GetActiveVersionsOutput]{
		ID: "list-active-pipeline-versions", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}/active-versions",
		Summary: "Get active pipeline versions", Tag: tagPipelines,
		Description: "Returns the currently active versions for a pipeline, including traffic splits.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetActiveVersions,
	})

	Add(t, Op[UpdateCanaryInput, UpdateCanaryOutput]{
		ID: "update-pipeline-canary", Method: http.MethodPatch, Path: "/v2/pipelines/{pipeline_id}/canary",
		Summary: "Update canary traffic", Tag: tagCanaryDeployments,
		Description: "Adjusts the traffic percentage for an active canary deployment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdateCanaryDeployment,
	})

	Add(t, Op[GetCanaryStatusInput, GetCanaryStatusOutput]{
		ID: "get-pipeline-canary", Method: http.MethodGet, Path: "/v2/pipelines/{pipeline_id}/canary",
		Summary: "Get canary deployment status", Tag: tagCanaryDeployments,
		Description: "Returns the current canary deployment status with version comparison metrics.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetCanaryStatus,
	})

	Add(t, Op[RollbackCanaryInput, RollbackCanaryOutput]{
		ID: "rollback-pipeline-canary", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/canary/rollback",
		Summary: "Rollback canary deployment", Tag: tagCanaryDeployments,
		Description: "Immediately rolls back a canary deployment to 0% target traffic.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleRollbackCanaryDeployment,
	})

	Add(t, Op[GetSharedPipelineSimulationInput, GetSharedPipelineSimulationOutput]{
		ID: "get-shared-pipeline-simulation", Method: http.MethodPost, Path: "/v2/pipeline-simulations/shared",
		Summary: "Get a shared pipeline simulation", Tag: tagPipelines,
		Description: "Returns the steps and the order of a shared simulation, without injected errors, costs or job ids. A caller of another project gets 404. The token goes in the body, so that no log of paths holds it.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionPipelinesRead), Limit: PerMinute(simulateRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: s.handleGetSharedPipelineSimulation,
	})

	Add(t, Op[RunPipelineTestSuiteInput, RunPipelineTestSuiteOutput]{
		ID: "run-pipeline-test-suite", Method: http.MethodPost, Path: "/v2/pipeline-test-suites/run",
		Summary: "Run pipeline tests", Tag: tagPipelines,
		Description: "Plays each test in memory, with the mocks as the answers of its steps, and checks how the run ends. Nothing is stored or called. At most 100 tests and 10 seconds. The answer is 200 when tests fail too: read passed.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionPipelinesRead), Limit: PerMinute(suiteRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodePayloadTooLarge, CodeRateLimited, CodeInternalError},
		Handle: s.handleRunPipelineTestSuite,
	})

	Add(t, Op[CreateCanaryInput, CreateCanaryOutput]{
		ID: "create-pipeline-canary", Method: http.MethodPost, Path: "/v2/pipelines/{pipeline_id}/canary",
		Summary: "Create canary deployment", Tag: tagCanaryDeployments,
		Description: "Creates a canary deployment to gradually shift traffic from one pipeline version to another.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleCreateCanaryDeployment,
	})
}
