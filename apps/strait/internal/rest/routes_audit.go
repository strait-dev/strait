package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerAudit(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/audit-events"})

	Add(t, Op[ListAuditEventsInput, ListAuditEventsOutput]{
		ID: "list-audit-events", Method: http.MethodGet, Path: "/v2/audit-events",
		Summary: "List audit events", Tag: tagAudit,
		Description: "Returns a paginated list of audit events for the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAuditRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListAuditEvents,
	})

	Add(t, Op[ExportAuditEventsInput, ExportAuditEventsOutput]{
		ID: "export-audit-events", Method: http.MethodGet, Path: "/v2/audit-events/export",
		Summary: "Export audit events", Tag: tagAudit,
		Description: "Exports audit events in chain order as CSV, JSON or NDJSON, with their hashes and signatures. A response cut short by the row cap ends with a marker whose next value continues the export.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAuditRead),
		Status:  http.StatusOK,
		Answers: []string{mediaTypeJSON, mediaTypeNDJSON, mediaTypeCSV},
		Errors:  []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle:  s.handleExportAuditEvents,
	})

	Add(t, Op[VerifyAuditChainInput, VerifyAuditChainOutput]{
		ID: "verify-audit-events", Method: http.MethodGet, Path: "/v2/audit-events/verify",
		Summary: "Verify audit chain", Tag: tagAudit,
		Description: "Verifies the integrity of the audit event hash chain.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAuditRead), Limit: LimitAuditVerify,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleVerifyAuditChain,
	})

	Add(t, Op[GetAuditEventInput, GetAuditEventOutput]{
		ID: "get-audit-event", Method: http.MethodGet, Path: "/v2/audit-events/{audit_event_id}",
		Summary: "Get an audit event", Tag: tagAudit,
		Description: "Returns a single audit event scoped to the current project. The read itself is audited.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAuditRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetAuditEvent,
	})

	Add(t, Op[ListDeadletterInput, ListDeadletterOutput]{
		ID: "list-audit-dead-letters", Method: http.MethodGet, Path: "/v2/instance/audit-dead-letters",
		Summary: "List audit deadletter entries", Tag: tagAudit,
		Description: "Returns a paginated list of audit events that failed to persist to the chain and are awaiting reclamation. Admin-only.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleListDeadletter,
	})

	Add(t, Op[ReplayDeadletterInput, ReplayDeadletterOutput]{
		ID: "replay-audit-dead-letter", Method: http.MethodPost, Path: "/v2/instance/audit-dead-letters/{audit_dead_letter_id}/replay",
		Summary: "Replay an audit deadletter entry", Tag: tagAudit,
		Description: "Moves a deadletter entry into the primary audit chain and removes it from the DLQ on success. Admin-only.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleReplayDeadletter,
	})

	Add(t, Op[DropDeadletterInput, DropDeadletterOutput]{
		ID: "delete-audit-dead-letter", Method: http.MethodDelete, Path: "/v2/instance/audit-dead-letters/{audit_dead_letter_id}",
		Summary: "Drop an audit deadletter entry", Tag: tagAudit,
		Description: "Permanently deletes a deadletter entry, accepting data loss. Admin-only. The drop itself is audited.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleDropDeadletter,
	})

	Add(t, Op[RotateAuditSigningKeyInput, RotateAuditSigningKeyOutput]{
		ID: "rotate-audit-key", Method: http.MethodPost, Path: "/v2/instance/projects/{project_id}/rotate-audit-key",
		Summary: "Rotate the audit signing key", Tag: tagAudit,
		Description: "Rotates the per-project HMAC signing key for the audit chain. Stores the new per-epoch key encrypted and emits an is_anchor=TRUE audit.key_rotated event under the new key. Admin-only.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleRotateAuditSigningKey,
	})

	Add(t, Op[UpdateAuditExportCapInput, UpdateAuditExportCapOutput]{
		ID: "update-audit-export-cap", Method: http.MethodPatch, Path: "/v2/instance/projects/{project_id}/audit-export-cap",
		Summary: "Update audit export row cap", Tag: tagAudit,
		Description: "Sets the per-project row cap applied to audit export streams. 0 re-inherits the server default. Admin-only, audited.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdateAuditExportCap,
	})
}
