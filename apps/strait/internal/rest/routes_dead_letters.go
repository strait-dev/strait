package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerDeadLetters(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/dead-letters"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/pipeline-dead-letters"})

	Add(t, Op[ListDeadLettersInput, RunPageOutput]{
		ID: "list-dead-letters", Method: http.MethodGet, Path: "/v2/dead-letters",
		Summary: "List dead letters", Tag: tagRuns,
		Description: "Lists the runs that used every attempt. Hidden runs are in it only for a caller with dead-letters:replay, and masked=true answers 403 without it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeadLettersRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleListDeadLetters,
	})

	Add(t, Op[AdminDLQRunInput, AdminDLQAckOutput]{
		ID: "unhide-dead-letter", Method: http.MethodPost, Path: "/v2/dead-letters/{run_id}/unhide",
		Summary: "Unmask a dead-letter run (admin)", Tag: tagAdminDLQ,
		Description: "Clears visible_until on a dead-letter run so it is no longer hidden by the caps or the age limit of the queue. A hidden run answers 404 everywhere else. Requires the dead-letters:replay permission.",
		Plane:       PlaneCustomer, Permission: NeedsInHandler(domain.PermissionDeadLettersReplay),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleAdminUnmaskDLQ,
	})

	Add(t, Op[AdminDLQRunInput, AdminDLQAckOutput]{
		ID: "purge-dead-letter", Method: http.MethodPost, Path: "/v2/dead-letters/{run_id}/purge",
		Summary: "Purge a dead-letter run (admin)", Tag: tagAdminDLQ,
		Description: "Hard-deletes a dead-letter run. Requires the dead-letters:purge permission.",
		Plane:       PlaneCustomer, Permission: NeedsInHandler(domain.PermissionDeadLettersPurge),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleAdminPurgeDLQ,
	})

	Add(t, Op[ListPipelineDeadLettersInput, ListPipelineDeadLettersOutput]{
		ID: "list-pipeline-dead-letters", Method: http.MethodGet, Path: "/v2/pipeline-dead-letters",
		Summary: "List pipeline dead letters", Tag: "Pipeline Dead Letters",
		Description: "Returns the pipeline events of the project that failed on the first try and on ten retries, newest first. Requires the dead-letters:read permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeadLettersRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleListPipelineDeadLetters,
	})

	Add(t, Op[ReplayPipelineDeadLetterInput, ReplayPipelineDeadLetterOutput]{
		ID: "replay-pipeline-dead-letter", Method: http.MethodPost, Path: "/v2/pipeline-dead-letters/{pipeline_dead_letter_id}/replay",
		Summary: "Replay a pipeline dead letter", Tag: "Pipeline Dead Letters",
		Description: "Removes the dead letter and tries its event again at once, with a fresh set of retries. Requires dead-letters:replay and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeadLettersReplay),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleReplayPipelineDeadLetter,
	})
}
