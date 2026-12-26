package rest

import (
	"errors"
	"net/http"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/projects"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/usage"
)

// errorKind is how one error of a module is answered: one status and one code, wherever it comes from.
type errorKind struct {
	err    error
	status int
	// code is the code of the answer, and empty for the one its status stands for.
	code string
	// message is what the caller reads, and empty for the text of err. What an error was wrapped with is not sent,
	// because it may name something inside the server.
	message string
	// explains marks an error that its module wraps with a reason written for the caller, so the whole text is sent.
	explains bool
}

// What a caller reads when the project or the role is not there, or is not theirs.
const (
	messageProjectNotFound     = "project not found"
	messageRoleNotFound        = "role not found"
	messageRunNotFound         = "run not found"
	messageJobNotFound         = "job not found"
	messageEnvironmentNotFound = "environment not found"
)

// errorKinds is the one table from an error of a module to its answer. An error that wraps two of them has the answer
// of the first, so an error comes before what it is made of. A handler answers one of these itself only where the same
// error means something else there, such as a job that a body names and that does not exist.
var errorKinds = []errorKind{
	{err: store.ErrRunAlreadyReplayed, status: http.StatusConflict, message: "the run was already replayed"},

	// The status of a run, also when it changed between the check and the write.
	{err: runs.ErrInvalidRunStatus, status: http.StatusConflict, code: ErrorCodeInvalidRunStatus},
	{err: store.ErrRunConflict, status: http.StatusConflict, code: ErrorCodeInvalidRunStatus, message: runStatusChanged},
	{err: store.ErrPipelineRunStatusConflict, status: http.StatusConflict, code: ErrorCodeInvalidRunStatus, message: runStatusChanged},
	{err: domain.ErrPipelineRunNotPaused, status: http.StatusConflict, code: ErrorCodeInvalidRunStatus},
	{err: domain.ErrRunCanceled, status: http.StatusConflict, code: ErrorCodeInvalidRunStatus},

	// Operations on a run.
	{err: store.ErrRunNotFound, status: http.StatusNotFound, message: messageRunNotFound},
	{err: store.ErrPipelineRunNotFound, status: http.StatusNotFound, message: messageRunNotFound},
	{err: store.ErrPipelineStepRunNotFound, status: http.StatusNotFound, message: "the run has no such step"},
	{err: store.ErrCheckpointNotFound, status: http.StatusNotFound, message: "checkpoint not found"},
	{err: runs.ErrNotSupportedByKind, status: http.StatusUnprocessableEntity, code: ErrorCodeNotSupportedForKind},
	{err: runs.ErrRunTargetOutOfReach, status: http.StatusForbidden, message: "the run starts a job in another environment; use a project-wide key"},
	{err: runs.ErrReasonTooLong, status: http.StatusBadRequest},
	{err: runs.ErrInvalidReplay, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrStepOverrideRefused, status: http.StatusBadRequest, explains: true},
	{err: runs.ErrReplayTargetMissing, status: http.StatusConflict, message: replayTargetGone},
	{err: runs.ErrReplayTargetDisabled, status: http.StatusConflict, message: replayTargetGone},
	{err: store.ErrWorkflowNotReplayable, status: http.StatusConflict, message: replayTargetGone},
	{err: domain.ErrRetryRefused, status: http.StatusConflict, explains: true},
	{err: domain.ErrUndoRefused, status: http.StatusConflict, explains: true},

	// What a trigger is refused for.
	{err: domain.ErrJobDisabled, status: http.StatusBadRequest},
	{err: domain.ErrPipelineDisabled, status: http.StatusConflict},
	{err: domain.ErrPipelineRunLimit, status: http.StatusConflict, message: "pipeline is at max_concurrent_runs"},
	{err: domain.ErrPipelinePolicyViolation, status: http.StatusConflict, explains: true},
	{err: domain.ErrEnvironmentArchived, status: http.StatusConflict},
	{err: domain.ErrIdempotencyConflict, status: http.StatusConflict, message: "idempotency key conflict: a run with this key is already active"},
	{err: domain.ErrCronFireAlreadyRun, status: http.StatusConflict},
	{err: domain.ErrParentDeadlinePassed, status: http.StatusBadRequest},
	{err: domain.ErrWorkflowInputInvalid, status: http.StatusBadRequest, explains: true},
	{err: pipelines.ErrNoSteps, status: http.StatusConflict, message: "pipeline has no steps"},
	{err: pipelines.ErrProjectNotRunnable, status: http.StatusNotFound, message: "project not found or not active"},

	// Definitions, and the lists of them.
	{err: domain.ErrSlugCharacters, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrTimezone, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrPayloadSchema, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrCronTimezone, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrCronExpression, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrScheduleTooFrequent, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrWindowNeverOpens, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrScheduleTargetKind, status: http.StatusBadRequest},
	{err: domain.ErrScheduleName, status: http.StatusBadRequest},
	{err: domain.ErrScheduleOverlap, status: http.StatusBadRequest},
	{err: domain.ErrSchedulePayload, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrSchedulePayloadJSON, status: http.StatusBadRequest},
	{err: domain.ErrSchedulePauseReason, status: http.StatusBadRequest},
	{err: store.ErrScheduleNotFound, status: http.StatusNotFound, message: "schedule not found"},
	{err: store.ErrScheduleTargetNotFound, status: http.StatusNotFound, message: "schedule target not found"},
	{err: store.ErrScheduleNameTaken, status: http.StatusConflict, message: "the target already has a schedule with this name"},
	{err: store.ErrScheduleLimit, status: http.StatusConflict, message: "the target has too many schedules"},
	{err: domain.ErrInvalidDeclaredError, status: http.StatusBadRequest, explains: true},
	{err: domain.ErrInvalidPageCursor, status: http.StatusBadRequest},
	{err: store.ErrJobVersionNotFound, status: http.StatusNotFound, message: "job version not found"},
	{err: store.ErrJobNotFound, status: http.StatusNotFound, message: messageJobNotFound},
	{err: store.ErrJobHasActiveRuns, status: http.StatusConflict, message: "job has active runs: cancel them first or wait for completion"},
	{err: store.ErrJobUsedByPipeline, status: http.StatusConflict, message: "job is used by a step of a pipeline"},
	{err: domain.ErrCanaryNotFound, status: http.StatusNotFound},
	{err: store.ErrPipelineNotFound, status: http.StatusNotFound, message: "pipeline not found"},
	{err: store.ErrPipelineVersionNotFound, status: http.StatusNotFound, message: "pipeline version not found"},
	{err: store.ErrPipelineHasActiveRuns, status: http.StatusConflict, message: "pipeline has active runs: cancel them before deleting"},
	{err: store.ErrPipelineStepJobNotFound, status: http.StatusBadRequest, message: "a step names a job that does not exist"},
	{err: store.ErrPipelineStepRefTaken, status: http.StatusBadRequest, explains: true},
	{err: store.ErrPipelineDraftNotFound, status: http.StatusNotFound, message: "pipeline has no draft"},
	{err: store.ErrPipelineDraftChanged, status: http.StatusConflict, message: "the draft was changed or published meanwhile"},
	{err: store.ErrPipelineDraftStale, status: http.StatusConflict, message: "the pipeline has a newer version than the one the draft was made from: " +
		"save the draft again with that version as base_version"},
	{err: store.ErrDeploymentVersionNotFound, status: http.StatusNotFound, message: "deployment version not found"},
	{err: store.ErrDeploymentVersionNotFinalized, status: http.StatusConflict, message: "deployment version must be finalized before it is promoted"},
	{err: store.ErrDeploymentManifestMismatch, status: http.StatusConflict, message: "manifest_checksum is not the checksum of the manifest: " +
		"the deployment was not finalized"},

	// Projects, environments and secrets.
	{err: projects.ErrProjectNotFound, status: http.StatusNotFound, message: messageProjectNotFound},
	{err: store.ErrProjectNotFound, status: http.StatusNotFound, message: messageProjectNotFound},
	{err: store.ErrProjectDeleted, status: http.StatusNotFound, message: messageProjectNotFound},
	{err: projects.ErrProjectSuspended, status: http.StatusForbidden, message: "project is suspended"},
	{err: projects.ErrActiveRuns, status: http.StatusConflict, message: "project has active runs: cancel them first"},
	{err: domain.ErrInvalidProjectSettings, status: http.StatusBadRequest, explains: true},
	{err: store.ErrEnvironmentParentNotFound, status: http.StatusNotFound, message: "parent environment not found"},
	{err: projects.ErrEnvironmentNotFound, status: http.StatusNotFound, message: messageEnvironmentNotFound},
	{err: store.ErrEnvironmentNotFound, status: http.StatusNotFound, message: messageEnvironmentNotFound},
	{err: projects.ErrStandardEnvironmentProtected, status: http.StatusForbidden, message: "cannot delete standard environment"},
	{err: store.ErrEnvironmentHasChildren, status: http.StatusConflict, message: "other environments inherit from this one"},
	{err: projects.ErrEnvironmentInUse, status: http.StatusConflict, message: "jobs still run in this environment"},
	{err: projects.ErrParentCycle, status: http.StatusBadRequest, message: "environment cannot inherit from itself"},
	{err: projects.ErrParentDepthExceeded, status: http.StatusBadRequest, message: "environment inheritance is too deep"},
	{err: projects.ErrSecretExists, status: http.StatusConflict, message: "a secret with this key already exists in this scope"},
	{err: projects.ErrSecretNotFound, status: http.StatusNotFound, message: "secret not found"},
	{err: projects.ErrSealUnavailable, status: http.StatusServiceUnavailable, message: "values cannot be sealed right now"},

	// Who may do what.
	{err: domain.ErrAPIKeyExpired, status: http.StatusConflict},
	{err: access.ErrAdminOnly, status: http.StatusForbidden, message: access.AdminOnlyReason},
	{err: access.ErrLastAdmin, status: http.StatusConflict, message: access.LastAdminReason},
	{err: store.ErrRoleNotFound, status: http.StatusNotFound, message: messageRoleNotFound},
	{err: store.ErrRoleParentCycle, status: http.StatusBadRequest, message: "parent role would create a cycle"},

	// Approvals. The refusal of somebody who must not know of the approval is a not found and an ErrNotApprover.
	{err: approvals.ErrApprovalNotFound, status: http.StatusNotFound, explains: true},
	{err: approvals.ErrRouteNotFound, status: http.StatusNotFound, explains: true},
	{err: approvals.ErrNotApprover, status: http.StatusForbidden, explains: true},
	{err: approvals.ErrAlreadyDecided, status: http.StatusConflict, explains: true},
	{err: approvals.ErrExpired, status: http.StatusConflict, explains: true},
	{err: approvals.ErrInvalidRequest, status: http.StatusBadRequest, explains: true},
	{err: approvals.ErrUnknownReasonCode, status: http.StatusBadRequest, explains: true},
	{err: approvals.ErrInvalidEdit, status: http.StatusBadRequest, explains: true},
	{err: approvals.ErrInvalidRoute, status: http.StatusBadRequest, explains: true},
	{err: approvals.ErrInvalidSettings, status: http.StatusBadRequest, explains: true},

	// Cost budgets.
	{err: usage.ErrBudgetInvalid, status: http.StatusBadRequest, explains: true},
	{err: usage.ErrBudgetHoldNotPaused, status: http.StatusConflict, code: ErrorCodeInvalidRunStatus, message: "the run is no longer held"},
	{err: usage.ErrBudgetApprovalForbidden, status: http.StatusForbidden, message: budgetApprovalRefused},
	{err: store.ErrCostBudgetNotFound, status: http.StatusNotFound, message: "cost budget not found"},
	{err: store.ErrCostOrganizationNotFound, status: http.StatusNotFound, message: "organization not found"},
	{err: store.ErrCostHoldNotFound, status: http.StatusNotFound, message: "the run is not held by a cost budget"},
}

const (
	runStatusChanged = "the status of the run changed meanwhile"
	replayTargetGone = "what the run executes is gone, disabled or archived"
)

// taggedStatus is the status for the kind of a tagged domain error. Those errors never carry the input that caused
// them, so their text is sent as it is.
var taggedStatus = map[domain.ErrorKind]int{
	domain.ErrorKindInvalid:  http.StatusBadRequest,
	domain.ErrorKindNotFound: http.StatusNotFound,
	domain.ErrorKindConflict: http.StatusConflict,
	domain.ErrorKindTooLarge: http.StatusRequestEntityTooLarge,
}

// isServerFault reports a typed domain error that says the server, its settings or its stored rows are wrong. No
// request causes one, so it is a 500 although its kind may be "invalid".
func isServerFault(err error) bool {
	return isA[*domain.UnknownValueError](err) || isA[*domain.InvalidFailureReasonError](err) ||
		isA[*domain.RunDefinitionError](err) || isA[*domain.UndecodableError](err) ||
		isA[*domain.ConfigError](err) || isA[*domain.FieldError](err) ||
		// What customer code answered or declared is stored on the run. It is never the answer to a request.
		isA[*domain.EndpointError](err) || isA[*domain.DeclaredError](err)
}

func isA[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}

// kindAnswer reads err in the table. It reports false for an error that is in none of its rows.
func kindAnswer(err error) (errorAnswer, bool) {
	for _, kind := range errorKinds {
		if !errors.Is(err, kind.err) {
			continue
		}
		message := kind.message
		switch {
		case kind.explains:
			message = err.Error()
		case message == "":
			message = kind.err.Error()
		}
		return errorAnswer{status: kind.status, body: APIError{Code: kind.code, Message: message}, cause: err}, true
	}
	if isServerFault(err) {
		return errorAnswer{}, false
	}
	if isA[*domain.InvalidTransitionError](err) {
		return errorAnswer{status: http.StatusConflict, body: APIError{Code: ErrorCodeInvalidRunStatus, Message: runStatusChanged}, cause: err}, true
	}
	if tagged, ok := errors.AsType[domain.TaggedError](err); ok {
		return errorAnswer{status: taggedStatus[tagged.ErrorKind()], body: APIError{Message: tagged.Error()}, cause: err}, true
	}
	return errorAnswer{}, false
}

// kindError is kindAnswer as the error a typed handler returns, and nil for an error that is in none of its rows.
func kindError(err error) error {
	answer, ok := kindAnswer(err)
	if !ok {
		return nil
	}
	return &typedAPIError{status: answer.status, apiError: answer.body}
}
