package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerRuns(t *Table) {
	t.Section(Section{Plane: PlaneStream, Prefix: "/v2/runs/{run_id}/stream"})
	t.Section(Section{Plane: PlaneStream, Prefix: "/v2/runs/{run_id}/log-stream"})
	t.Section(Section{Plane: PlaneStream, Prefix: "/v2/runs/{run_id}/chunk-stream"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/runs"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/runs/{run_id}"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/bulk-triggers"})

	Add(t, Op[streamRunInput, struct{}]{
		ID: "stream-run", Method: http.MethodGet, Path: "/v2/runs/{run_id}/stream",
		Summary: "Stream run updates", Tag: tagRuns,
		Description: "Opens an SSE stream for real-time updates on a run's execution. A status_change message carries its public id in event_id (evt_), its number in seq, which orders the events of one object, and the shape of its payload in version, 1 today.",
		Plane:       PlaneStream, Permission: Needs(streamPermission),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeGone, CodeValidationFailed, CodeInternalError},
		Serve:  s.handleRunStream,
	})

	Add(t, Op[streamRunInput, struct{}]{
		ID: "stream-run-logs", Method: http.MethodGet, Path: "/v2/runs/{run_id}/log-stream",
		Summary: "Stream run logs", Tag: tagRuns,
		Description: "Opens an SSE stream of the log lines a worker sends for a run. Each line is an event named log whose data holds run_id, level, message and timestamp_unix_ms. Lines are forwarded as they arrive and are not replayed. A run in http execution mode sends none.",
		Plane:       PlaneStream, Permission: Needs(streamPermission),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeValidationFailed, CodeInternalError, CodeServiceUnavailable},
		Serve:  s.handleRunLogStream,
	})

	// The ID keeps its first name, which generated clients use.
	Add(t, Op[streamRunInput, struct{}]{
		ID: "stream-run-chunks", Method: http.MethodGet, Path: "/v2/runs/{run_id}/chunk-stream",
		Summary: "Stream run chunks", Tag: tagRuns,
		Description: "Opens an SSE stream of the output chunks published for a run. Chunks are forwarded as they are published and are not stored or replayed. A run in a terminal state answers 410.",
		Plane:       PlaneStream, Permission: Needs(streamPermission),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeValidationFailed, CodeGone, CodeInternalError, CodeServiceUnavailable},
		Serve:  s.handleRunChunkStream,
	})

	Add(t, Op[downloadRunValueInput, downloadRunValueOutput]{
		ID: "download-run-payload", Method: http.MethodGet, Path: "/v2/runs/{run_id}/payload",
		Summary: "Download the payload of a run", Tag: tagRuns,
		Description: "Streams the payload of a run as a file, both one that is in the run and one that is kept in object storage, where the run holds payload_ref. It needs runs:read, as the run does. A response shorter than its Content-Length failed the check of its hash.",
		Plane:       PlaneDownload, Permission: Needs(domain.PermissionRunsRead),
		Status:  http.StatusOK,
		Answers: []string{mediaTypeBytes},
		Errors:  []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError, CodeNotImplemented, CodeServiceUnavailable},
		Serve:   s.handleReadRunPayload,
	})

	Add(t, Op[downloadRunValueInput, downloadRunValueOutput]{
		ID: "download-run-result", Method: http.MethodGet, Path: "/v2/runs/{run_id}/result",
		Summary: "Download the result of a run", Tag: tagRuns,
		Description: "Streams the result of a run as a file, both one that is in the run and one that is kept in object storage, where the run holds result_ref. It needs runs:read, as the run does. A response shorter than its Content-Length failed the check of its hash.",
		Plane:       PlaneDownload, Permission: Needs(domain.PermissionRunsRead),
		Status:  http.StatusOK,
		Answers: []string{mediaTypeBytes},
		Errors:  []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError, CodeNotImplemented, CodeServiceUnavailable},
		Serve:   s.handleReadRunResult,
	})

	Add(t, Op[GetDebugBundleInput, GetDebugBundleOutput]{
		ID: "get-debug-bundle", Method: http.MethodGet, Path: "/v2/runs/{run_id}/debug-bundle",
		Summary: "Get debug bundle", Tag: tagRuns,
		Description: "Returns what is stored of a job, workflow or pipeline run, read in one moment and in time order. A part that does not hold everything is named in truncated. Secrets, query values of URLs, header values, error texts and the hidden fields of the project settings are replaced by hashes. No parameter turns this off. Support staff read it with the key of a support grant, and get hashes of payloads, outputs, keys, tag values and URL paths too, unless the grant allows values.",
		Plane:       PlaneSupportBundle, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Serve:  s.handleReadDebugBundle,
	})

	Add(t, Op[ListRunsInput, RunPageOutput]{
		ID: "list-runs", Method: http.MethodGet, Path: "/v2/runs",
		Summary: "List runs", Tag: tagRuns,
		Description: "Lists the runs of jobs, pipelines and workflows, the newest first. A run in a list has no payload, no result and no dispatch trace. A key of one environment sees the runs that are in it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleListRuns,
	})

	Add(t, Op[BulkCancelRunsInput, BulkCancelRunsOutput]{
		ID: "bulk-cancel-runs", Method: http.MethodPost, Path: "/v2/runs/bulk-cancel",
		Summary: "Cancel many runs", Tag: tagRuns,
		Description: "Cancels the runs of any kind that run_ids names, at most 500, or the runs of jobs that match the filter and have not started, at most 10,000. It answers 200 with a result for each run, also when every one failed.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleBulkCancelRuns,
	})

	Add(t, Op[BulkReplayRunsInput, BulkReplayRunsOutput]{
		ID: "bulk-replay-runs", Method: http.MethodPost, Path: "/v2/runs/bulk-replay",
		Summary: "Replay many runs", Tag: tagRuns,
		Description: "Replays the runs of any kind that run_ids names, at most 500, each as the replay of one run does, from the one start that from gives. It answers 200 with a result for each run, also when every one failed.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleBulkReplayRuns,
	})

	Add(t, Op[GetRunInput, GetRunOutput]{
		ID: "get-run", Method: http.MethodGet, Path: "/v2/runs/{run_id}",
		Summary: "Get a run", Tag: tagRuns,
		Description: "Returns a run of a job, a pipeline or a workflow. target is what it executes and the version it is pinned to, and job or pipeline holds what only that kind has.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetRun,
	})

	Add(t, Op[UpdateRunInput, GetRunOutput]{
		ID: "update-run", Method: http.MethodPatch, Path: "/v2/runs/{run_id}",
		Summary: "Update a run", Tag: tagRuns,
		Description: "Turns debug mode of a run on or off. A run that has ended can be changed too: its debug bundle then says that capture started late. A pipeline run answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleUpdateRun,
	})

	Add(t, Op[CancelRunInput, RunControlOutput]{
		ID: "cancel-run", Method: http.MethodPost, Path: "/v2/runs/{run_id}/cancel",
		Summary: "Cancel a run", Tag: tagRuns,
		Description: "Cancels a run of any kind and the runs below it. A run that is canceled already answers 200, and one that ended in another way 409 invalid_run_status. A call under way for a workflow run is refused at its next save, and the cleanups it registered run after.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleCancelRun,
	})

	Add(t, Op[RunControlInput, RunControlOutput]{
		ID: "pause-run", Method: http.MethodPost, Path: "/v2/runs/{run_id}/pause",
		Summary: "Pause a run", Tag: tagRuns,
		Description: "Pauses a run of any kind. A running workflow run goes on until its call ends, so that the step in flight is saved, and is then paused: pause_requested says so. The steps of a pipeline run are paused with it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handlePauseRun,
	})

	Add(t, Op[RunControlInput, RunControlOutput]{
		ID: "resume-run", Method: http.MethodPost, Path: "/v2/runs/{run_id}/resume",
		Summary: "Resume a run", Tag: tagRuns,
		Description: "Lets a paused run of any kind go on.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleResumeRun,
	})

	Add(t, Op[ReplayRunInput, ReplayRunOutput]{
		ID: "replay-run", Method: http.MethodPost, Path: "/v2/runs/{run_id}/replay",
		Summary: "Replay a run", Tag: tagRuns,
		Description: "Makes a new run of what an ended run executed, with the same input, and links it in replay_of_run_id. A run that has not ended answers 409 invalid_run_status. A dead letter is replayed once: the second time answers 409 with the id of the first replay in replay_run_id. It needs runs:write, or the permission to trigger what the run executes; dead-letters:replay is enough for a dead letter. A start that the kind does not have answers 422 not_supported_for_kind. The new run counts against the quotas of the project as a trigger does. A repeated request with the same Idempotency-Key returns the first answer and starts no second run.",
		Plane:       PlaneCustomer, Permission: NeedsReplay, Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleReplayRun,
	})

	Add(t, Op[RescheduleRunInput, RescheduleRunOutput]{
		ID: "reschedule-run", Method: http.MethodPost, Path: "/v2/runs/{run_id}/reschedule",
		Summary: "Reschedule a run", Tag: tagRuns,
		Description: "Reschedules a queued run to execute at a different time. The new start and payload are held to what a trigger accepts: a start in the past or more than 30 days ahead, or a payload that breaks the schema of the run's job version, answers 400. A run that has started answers 409 invalid_run_status, and one of another kind 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeValidationFailed, CodeInternalError},
		Handle: s.handleRescheduleRun,
	})

	Add(t, Op[ResetIdempotencyKeyInput, struct{}]{
		ID: "delete-run-idempotency-key", Method: http.MethodDelete, Path: "/v2/runs/{run_id}/idempotency-key",
		Summary: "Reset idempotency key", Tag: tagRuns,
		Description: "Frees the idempotency key of a run that ended, so that another run may take it. A run that has not ended answers 409 invalid_run_status, and a pipeline run 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeValidationFailed, CodeInternalError},
		Handle: s.handleResetIdempotencyKey,
	})

	Add(t, Op[ListRunStepsInput, ListRunStepsOutput]{
		ID: "list-run-steps", Method: http.MethodGet, Path: "/v2/runs/{run_id}/steps",
		Summary: "List the steps of a run", Tag: tagRuns,
		Description: "Lists the steps of a pipeline run, or those that the code of a workflow run saved. A run of a job has none. A key of one environment sees the steps that ran in it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleListRunSteps,
	})

	Add(t, Op[GetRunTimelineInput, GetRunTimelineOutput]{
		ID: "get-run-timeline", Method: http.MethodGet, Path: "/v2/runs/{run_id}/timeline",
		Summary: "Get the timeline of a run", Tag: tagRuns,
		Description: "Returns when a run and the steps of a pipeline run started and ended, which steps ran at the same time and which are on the critical path.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetRunTimeline,
	})

	Add(t, Op[ListRunEventsInput, ListRunEventsOutput]{
		ID: "list-run-events", Method: http.MethodGet, Path: "/v2/runs/{run_id}/events",
		Summary: "List run events", Tag: tagRuns,
		Description: "Returns the event log for a specific run.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListRunEvents,
	})

	Add(t, Op[ListRunCheckpointsInput, ListRunCheckpointsOutput]{
		ID: "list-run-checkpoints", Method: http.MethodGet, Path: "/v2/runs/{run_id}/checkpoints",
		Summary: "List run checkpoints", Tag: tagRuns,
		Description: "Returns all checkpoints saved during a run's execution.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListRunCheckpoints,
	})

	Add(t, Op[ListRunOutputsInput, ListRunOutputsOutput]{
		ID: "list-run-outputs", Method: http.MethodGet, Path: "/v2/runs/{run_id}/outputs",
		Summary: "List run outputs", Tag: tagRuns,
		Description: "Returns all structured outputs produced by a run.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListRunOutputs,
	})

	Add(t, Op[ListRunLineageInput, RunPageOutput]{
		ID: "list-run-lineage", Method: http.MethodGet, Path: "/v2/runs/{run_id}/lineage",
		Summary: "List run lineage", Tag: tagRuns,
		Description: "Lists the runs of the lineage of a run: those that each went on from the one before. A pipeline run answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: s.handleListRunLineage,
	})

	Add(t, Op[GetRunDependencyStatusInput, GetRunDependencyStatusOutput]{
		ID: "get-run-dependencies", Method: http.MethodGet, Path: "/v2/runs/{run_id}/dependencies",
		Summary: "Get run dependency status", Tag: tagRuns,
		Description: "Returns the dependencies of the job of a run and whether they are satisfied. A run of another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: s.handleGetRunDependencyStatus,
	})

	Add(t, Op[ListRunStateInput, ListRunStateOutput]{
		ID: "list-run-state", Method: http.MethodGet, Path: "/v2/runs/{run_id}/state",
		Summary: "List run state", Tag: tagRuns,
		Description: "Returns all key-value pairs in the run's state store.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListRunState,
	})

	Add(t, Op[ListRunResourcesInput, ListRunResourcesOutput]{
		ID: "list-run-resource-snapshots", Method: http.MethodGet, Path: "/v2/runs/{run_id}/resource-snapshots",
		Summary: "List run resources", Tag: tagRuns,
		Description: "Returns resource utilization snapshots for a run.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListRunResources,
	})

	s.registerPipelineRunRoutes(t)

	Add(t, Op[ListBatchOperationsInput, ListBatchOperationsOutput]{
		ID: "list-bulk-triggers", Method: http.MethodGet, Path: "/v2/bulk-triggers",
		Summary: "List batch operations", Tag: "Batch Operations",
		Description: "Returns a paginated list of batch operations and their progress.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListBatchOperations,
	})

	Add(t, Op[GetBatchOperationInput, GetBatchOperationOutput]{
		ID: "get-bulk-trigger", Method: http.MethodGet, Path: "/v2/bulk-triggers/{bulk_trigger_id}",
		Summary: "Get a batch operation", Tag: "Batch Operations",
		Description: "Returns details and progress of a specific batch operation.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetBatchOperation,
	})

	Add(t, Op[CreateSSETokenInput, CreateSSETokenOutput]{
		ID: "create-stream-token", Method: http.MethodPost, Path: "/v2/stream-tokens",
		Summary: "Create SSE token", Tag: "Authentication",
		Description: "Issues a short-lived JWT for use as a query-param token in SSE endpoints.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleCreateSSEToken,
	})
}

// registerPipelineRunRoutes adds the routes of /v2/runs that only a run of a pipeline has.
func (s *Server) registerPipelineRunRoutes(t *Table) {
	Add(t, Op[GetRunGraphInput, GetRunGraphOutput]{
		ID: "get-run-graph", Method: http.MethodGet, Path: "/v2/runs/{run_id}/graph",
		Summary: "Get the graph of a pipeline run", Tag: tagRuns,
		Description: "Returns the steps of a pipeline run as a graph, with their status and the critical path. Only a pipeline run has one: a run of another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: s.handleGetRunGraph,
	})

	Add(t, Op[ListRunStepDecisionsInput, ListRunStepDecisionsOutput]{
		ID: "list-run-step-decisions", Method: http.MethodGet, Path: "/v2/runs/{run_id}/step-decisions",
		Summary: "List the decisions about steps", Tag: tagRuns,
		Description: "Lists why each step of a pipeline run ran, waited or was skipped. Only a pipeline run has them: a run of another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: s.handleListRunStepDecisions,
	})

	Add(t, Op[GetRunDebugViewInput, GetRunDebugViewOutput]{
		ID: "get-run-debug-view", Method: http.MethodGet, Path: "/v2/runs/{run_id}/debug-view",
		Summary: "Get the debug view of a pipeline run", Tag: tagRuns,
		Description: "Returns each step of a pipeline run with its status, times, cost, input and output, and what flows between the steps. Only a pipeline run has one: a run of another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: s.handleGetRunDebugView,
	})

	Add(t, Op[CompareRunsInput, CompareRunsOutput]{
		ID: "compare-runs", Method: http.MethodGet, Path: "/v2/runs/{run_id}/compare",
		Summary: "Compare two pipeline runs", Tag: tagRuns,
		Description: "Returns the steps whose status or duration differs between the run and the one in with_run_id, and those that only one of them has. Both have to be runs of a pipeline: another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: s.handleCompareRuns,
	})

	Add(t, Op[UndoRunInput, GetRunOutput]{
		ID: "undo-run", Method: http.MethodPost, Path: "/v2/runs/{run_id}/undo",
		Summary: "Undo a pipeline run", Tag: tagRuns,
		Description: "Starts the undo of a failed, timed out or canceled pipeline run and returns the run with undo_status running. The undo waits until no step is under way, then runs the compensation job of every step that completed, or that started and never answered, in reverse dependency order. The run keeps its status. 409 when no step has a compensation job or when the run was replayed. A run of another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleUndoRun,
	})

	Add(t, Op[GetRunUndoPlanInput, GetRunUndoPlanOutput]{
		ID: "get-run-undo-plan", Method: http.MethodGet, Path: "/v2/runs/{run_id}/undo-plan",
		Summary: "Get the undo plan of a pipeline run", Tag: tagRuns,
		Description: "Returns the undo of a pipeline run: the steps in the order they are undone, with the status of each once the undo made its plan. Before that it is a preview. Only a pipeline run has one: a run of another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: s.handleGetRunUndoPlan,
	})

	Add(t, Op[SkipRunStepInput, RunStepOutput]{
		ID: "skip-run-step", Method: http.MethodPost, Path: "/v2/runs/{run_id}/steps/{step_ref}/skip",
		Summary: "Skip a step of a pipeline run", Tag: tagRuns,
		Description: "Skips a step that has not run, and lets the run go on. A run of another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleSkipRunStep,
	})

	Add(t, Op[ForceCompleteRunStepInput, RunStepOutput]{
		ID: "force-complete-run-step", Method: http.MethodPost, Path: "/v2/runs/{run_id}/steps/{step_ref}/force-complete",
		Summary: "Complete a step of a pipeline run", Tag: tagRuns,
		Description: "Completes a step with the result in the body, whatever its status. A run of another kind answers 422 not_supported_for_kind.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleForceCompleteRunStep,
	})
}

// streamRunInput names the run of a stream in the OpenAPI document.
type streamRunInput struct {
	RunID string `path:"run_id" doc:"Run ID" example:"run_01HX8BQNP4"`
}
