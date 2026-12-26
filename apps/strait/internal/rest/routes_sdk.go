package rest

import "net/http"

// runTokenIsEnough is the permission of the routes a run calls for itself.
var runTokenIsEnough = NoPermission("The token of the run is enough.")

func (s *Server) registerSDK(t *Table) {
	t.Section(Section{Plane: PlaneRun, Prefix: "/v2/sdk/runs/{run_id}/memory"})

	Add(t, Op[workflowSaveStepsInput, workflowSaveStepsOutput]{
		ID: "sdk-save-workflow-steps", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/steps",
		Summary: "Save steps of a workflow run", Tag: tagSDK,
		Description: "Saves 1 to 100 steps of the call that holds the run, at most 1 MiB, all or none, and answers with each row as it is now. The client goes on with the saved row, not with what it sent. Only the claim of the token may save, inside its project and environment.",
		Plane:       PlaneWorkflowCall, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeGone, CodePayloadTooLarge, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Serve:  s.handleSaveWorkflowSteps,
	})

	Add(t, Op[workflowReadStepsInput, workflowReadStepsOutput]{
		ID: "sdk-read-workflow-steps", Method: http.MethodGet, Path: "/v2/sdk/runs/{run_id}/steps",
		Summary: "Read the journal of a workflow run", Tag: tagSDK,
		Description: "Returns a page of the journal of the run, at most 1 MiB, after the key in after. With seen, returns the waits that resolved after that number instead.",
		Plane:       PlaneWorkflowCall, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable},
		Serve:  s.handleReadWorkflowSteps,
	})

	Add(t, Op[SDKRunIDInput, SDKGetPayloadOutput]{
		ID: "sdk-get-payload", Method: http.MethodGet, Path: "/v2/sdk/runs/{run_id}/payload",
		Summary: "Get run payload", Tag: tagSDK,
		Description: "Returns the payload for a run so the SDK can begin execution.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleSDKGetPayload,
	})

	Add(t, Op[uploadValueInput, uploadValueOutput]{
		ID: "sdk-upload-value", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/values",
		Summary: "Upload a large value", Tag: tagSDK,
		Description: "Stores the body, up to 10 MB, as a value of the run and returns a reference to it. The run can then end with the reference as its result or give it to a child run as its payload. A value nothing refers to is deleted after a day. Content-Length is required. One run uploads at most 200 values and 500 MB.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeGone, CodeLengthRequired, CodePayloadTooLarge, CodeValidationFailed, CodeInternalError, CodeNotImplemented, CodeServiceUnavailable},
		Serve:  s.handleSDKUploadValue,
	})

	Add(t, Op[readValueInput, readValueOutput]{
		ID: "sdk-read-value", Method: http.MethodGet, Path: "/v2/sdk/runs/{run_id}/values/{value_id}",
		Summary: "Read a large value", Tag: tagSDK,
		Description: "Streams a value the run uploaded or refers to, such as its payload. The id is the last part of the key of the reference. A response shorter than its Content-Length failed the check of its hash.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status:  http.StatusOK,
		Answers: []string{mediaTypeBytes},
		Errors:  []ErrorCode{CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeGone, CodeInternalError, CodeNotImplemented, CodeServiceUnavailable},
		Serve:   s.handleSDKReadValue,
	})

	Add(t, Op[SDKEventsInput, SDKEventsOutput]{
		ID: "sdk-create-events", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/events",
		Summary: "Send events of a run", Tag: tagSDK,
		Description: "Sends up to 500 events of the running job in one request: lines of its log, and annotations, which also join the metadata of the run. The run's timeline keeps 10,000 events; the response counts the ones that did not fit.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeGone, CodeValidationFailed, CodeInternalError},
		Handle: s.handleSDKEvents,
	})

	Add(t, Op[SDKProgressInput, SDKProgressOutput]{
		ID: "sdk-report-progress", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/progress",
		Summary: "Report execution progress", Tag: tagSDK,
		Description: "Reports execution progress as a percentage for monitoring.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleSDKProgress,
	})

	Add(t, Op[SDKRunIDInput, SDKHeartbeatOutput]{
		ID: "sdk-heartbeat", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/heartbeat",
		Summary: "Send a heartbeat", Tag: tagSDK,
		Description: "Sends a heartbeat to indicate the run is still actively executing.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleSDKHeartbeat,
	})

	Add(t, Op[SDKCheckpointInput, SDKCheckpointOutput]{
		ID: "sdk-create-checkpoint", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/checkpoints",
		Summary: "Save a checkpoint", Tag: tagSDK,
		Description: "Saves a checkpoint so the run can resume from this point on retry.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleSDKCheckpoint,
	})

	Add(t, Op[SDKOutputInput, SDKOutputOutput]{
		ID: "sdk-create-output", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/outputs",
		Summary: "Record an output", Tag: tagSDK,
		Description: "Records a structured output produced by the run.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleSDKOutput,
	})

	Add(t, Op[SDKCompleteInput, SDKCompleteOutput]{
		ID: "sdk-complete", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/complete",
		Summary: "Mark run as complete", Tag: tagSDK,
		Description: "Marks the run as successfully completed with optional result data.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodePayloadTooLarge, CodeInternalError},
		Handle: s.handleSDKComplete,
	})

	Add(t, Op[SDKFailInput, SDKFailOutput]{
		ID: "sdk-fail", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/fail",
		Summary: "Mark run as failed", Tag: tagSDK,
		Description: "Marks the run as failed with an error message and optional details.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleSDKFail,
	})

	Add(t, Op[SDKCostInput, SDKCostOutput]{
		ID: "sdk-report-cost", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/cost",
		Summary: "Report run cost", Tag: tagSDK,
		Description: "Records what this execution of the run has cost so far, as a total, and applies the run's per-run cost budgets to everything it has spent. When stop is true a budget was passed: a block budget ends a running run as non-retryable, and a hold budget pauses it. A report that would take the run past the project's max_reported_cost_per_run_microusd is rejected with 400 and the code run_cost_cap_exceeded, and records nothing.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeGone, CodeValidationFailed, CodeInternalError, CodeNotImplemented},
		Handle: s.handleSDKCost,
	})

	Add(t, Op[SDKSpawnInput, SDKSpawnOutput]{
		ID: "sdk-spawn", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/spawn",
		Summary: "Spawn a child run", Tag: tagSDK,
		Description: "Spawns a child run from within the current run for fan-out patterns. The child passes the same limits as a trigger, and a disabled or paused job refuses it. The project settings max_child_runs and max_lineage_depth bound how many runs a run starts and how deep its chain goes.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleSDKSpawn,
	})

	Add(t, Op[SDKContinueInput, SDKContinueOutput]{
		ID: "sdk-continue", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/continue",
		Summary: "Continue execution", Tag: tagSDK,
		Description: "Starts the next run of a chain. The calling run does not end: it goes on until its code returns. The new run passes the same limits as a trigger, a disabled or paused job refuses it, and it counts toward max_child_runs and max_lineage_depth of the project settings.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleSDKContinue,
	})

	Add(t, Op[SDKWaitForEventInput, SDKWaitForEventOutput]{
		ID: "sdk-wait-for-event", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/wait-for-event",
		Summary: "Wait for an external event", Tag: tagSDK,
		Description: "Pauses the run until an external event with the specified key is received. A key that starts with spawn-await: belongs to the server and is refused with 400.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleSDKWaitForEvent,
	})

	Add(t, Op[SDKSetStateInput, SDKSetStateOutput]{
		ID: "sdk-set-state", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/state",
		Summary: "Set run state", Tag: tagSDK,
		Description: "Sets a key-value pair in the run's state store.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleSDKSetState,
	})

	Add(t, Op[SDKRunIDInput, SDKListStateOutput]{
		ID: "sdk-list-state", Method: http.MethodGet, Path: "/v2/sdk/runs/{run_id}/state",
		Summary: "List run state", Tag: tagSDK,
		Description: "Returns all key-value pairs in the run's state store.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleSDKListState,
	})

	Add(t, Op[SDKGetStateInput, SDKGetStateOutput]{
		ID: "sdk-get-state", Method: http.MethodGet, Path: "/v2/sdk/runs/{run_id}/state/{state_key}",
		Summary: "Get a state value", Tag: tagSDK,
		Description: "Returns a specific value from the run's state store by key.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleSDKGetState,
	})

	Add(t, Op[SDKDeleteStateInput, struct{}]{
		ID: "sdk-delete-state", Method: http.MethodDelete, Path: "/v2/sdk/runs/{run_id}/state/{state_key}",
		Summary: "Delete a state value", Tag: tagSDK,
		Description: "Removes a key-value pair from the run's state store.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleSDKDeleteState,
	})

	Add(t, Op[SDKStreamChunkInput, SDKStreamChunkOutput]{
		ID: "sdk-create-chunk", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/chunks",
		Summary: "Send a stream chunk", Tag: tagSDK,
		Description: "Sends a streaming chunk for real-time output from runs.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleSDKStreamChunk,
	})

	Add(t, Op[SDKResourceSnapshotInput, SDKResourceSnapshotOutput]{
		ID: "sdk-create-resource-snapshot", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/resource-snapshots",
		Summary: "Save a resource snapshot", Tag: tagSDK,
		Description: "Reports the resource use of the run at one moment. It is stored only while the run is in debug mode, which stored in the answer says. Memory above 90% of its limit is an event of the run in any mode.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleSDKResourceSnapshot,
	})

	Add(t, Op[SDKSetMemoryInput, SDKSetMemoryOutput]{
		ID: "sdk-set-memory", Method: http.MethodPost, Path: "/v2/sdk/runs/{run_id}/memory/{memory_key}",
		Summary: "Set a memory value", Tag: tagSDK,
		Description: "Stores a value in persistent memory that survives across run attempts.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleSDKSetMemory,
	})

	Add(t, Op[SDKGetMemoryInput, SDKGetMemoryOutput]{
		ID: "sdk-get-memory", Method: http.MethodGet, Path: "/v2/sdk/runs/{run_id}/memory/{memory_key}",
		Summary: "Get a memory value", Tag: tagSDK,
		Description: "Retrieves a value from persistent memory by key.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleSDKGetMemory,
	})

	Add(t, Op[SDKRunIDInput, SDKListMemoryOutput]{
		ID: "sdk-list-memory", Method: http.MethodGet, Path: "/v2/sdk/runs/{run_id}/memory",
		Summary: "List memory entries", Tag: tagSDK,
		Description: "Returns all key-value pairs in persistent memory for the run's job.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleSDKListMemory,
	})

	Add(t, Op[SDKDeleteMemoryInput, struct{}]{
		ID: "sdk-delete-memory", Method: http.MethodDelete, Path: "/v2/sdk/runs/{run_id}/memory/{memory_key}",
		Summary: "Delete a memory value", Tag: tagSDK,
		Description: "Removes a key-value pair from persistent memory.",
		Plane:       PlaneRun, Permission: runTokenIsEnough,
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleSDKDeleteMemory,
	})
}
