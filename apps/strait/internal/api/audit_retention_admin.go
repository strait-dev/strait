package api

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

// Admin-only endpoints for a project's Record retention, the same setting as
// retention_record_days and retention_record_forever of the project settings.
// Access is restricted to internal-secret callers (requireAdmin) and tenant
// isolation is structural: the project_id always comes from the authenticated
// request context, so an admin key scoped to project A cannot read or mutate
// project B's retention by forging a URL.
//
// Semantics:
//   - GET reports the days the retention job applies: the setting, or
//     config.AuditRetentionDefaultDays when that is longer, with
//     inherited_from_default = true. 0 means every entry is kept.
//   - PUT days >= 365 = keep entries that many days.
//   - PUT days == 0   = keep every entry.
//   - anything else, or more than the configured retention limit = 400.
//
// Every mutation emits an audit.retention_updated event with old/new.

// GetAuditRetentionInput carries the path-bound project id. The
// authenticated project id from context is still the authoritative
// value; the path id is only used to reject cross-tenant requests.
type GetAuditRetentionInput struct {
	ID string `path:"id"`
}

// GetAuditRetentionOutput wraps the response body.
type GetAuditRetentionOutput struct {
	Body GetAuditRetentionResponse
}

// GetAuditRetentionResponse is the GET body. InheritedFromDefault is true when
// the deployment default decides Days.
type GetAuditRetentionResponse struct {
	ProjectID            string `json:"project_id"`
	Days                 int    `json:"days"`
	InheritedFromDefault bool   `json:"inherited_from_default"`
}

// UpdateAuditRetentionInput is the PUT body.
type UpdateAuditRetentionInput struct {
	ID   string `path:"id"`
	Body struct {
		Days int `json:"days"`
	}
}

// UpdateAuditRetentionOutput echoes the persisted setting so clients
// can confirm what landed without a follow-up GET.
type UpdateAuditRetentionOutput struct {
	Body UpdateAuditRetentionResponse
}

type UpdateAuditRetentionResponse struct {
	ProjectID string `json:"project_id"`
	Days      int    `json:"days"`
}

func (s *Server) handleGetAuditRetention(ctx context.Context, input *GetAuditRetentionInput) (*GetAuditRetentionOutput, error) {
	if err := s.requireAdmin(ctx); err != nil {
		return nil, err
	}

	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	// 404 (not 403) on cross-tenant to avoid enumeration of project ids.
	if input.ID != "" && input.ID != projectID {
		return nil, huma.Error404NotFound("audit retention not found")
	}

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	settings, err := s.projectService().Settings(ctx, scope)
	if err != nil {
		return nil, projectAPIError(err, "read the audit retention of")
	}

	var defaultDays int
	if s.config != nil {
		defaultDays = s.config.AuditRetentionDefaultDays
	}
	setting := domain.RecordRetention{Days: settings.RetentionRecordDays, Forever: settings.RetentionRecordForever}
	days := record.RetentionDays(setting, defaultDays)
	return &GetAuditRetentionOutput{Body: GetAuditRetentionResponse{
		ProjectID:            projectID,
		Days:                 days,
		InheritedFromDefault: !setting.Forever && days == record.RetentionDays(domain.RecordRetention{}, defaultDays),
	}}, nil
}

func (s *Server) handleSetAuditRetention(ctx context.Context, input *UpdateAuditRetentionInput) (*UpdateAuditRetentionOutput, error) {
	if err := s.requireAdmin(ctx); err != nil {
		return nil, err
	}

	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	// 404 (not 403) on cross-tenant to avoid enumeration of project ids.
	if input.ID != "" && input.ID != projectID {
		return nil, huma.Error404NotFound("audit retention not found")
	}

	if err := record.ValidateRetentionDays(input.Body.Days); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	if err := s.projectService().RequireWritable(ctx, scope); err != nil {
		return nil, projectAPIError(err, "change the audit retention of")
	}
	patch := auditRetentionPatch(input.Body.Days)
	if err := s.checkRetentionLimit(projectID, patch); err != nil {
		return nil, err
	}

	if err := s.commitAuditRetention(ctx, scope, projectID, input.Body.Days, patch); err != nil {
		return nil, err
	}

	if s.quotaCache != nil {
		s.quotaCache.InvalidateContext(ctx, projectID)
	}

	return &UpdateAuditRetentionOutput{Body: UpdateAuditRetentionResponse{
		ProjectID: projectID,
		Days:      input.Body.Days,
	}}, nil
}

// commitAuditRetention writes the retention and the entry that names the old and
// new setting on one transaction.
func (s *Server) commitAuditRetention(ctx context.Context, scope store.ProjectScope, projectID string, days int, patch domain.ProjectSettingsPatch) error {
	settings, err := s.projectService().Settings(ctx, scope)
	if err != nil {
		return projectAPIError(err, "read the audit retention of")
	}
	oldDays := settings.RetentionRecordDays
	if settings.RetentionRecordForever {
		oldDays = 0
	}

	audit, err := s.buildAuditEvent(ctx, domain.AuditActionRetentionUpdated, "project_settings", projectID, map[string]any{
		"old_days": oldDays,
		"new_days": days,
	})
	if err != nil {
		return internalError("failed to audit retention update", err)
	}
	if audit == nil {
		return huma.Error500InternalServerError("failed to audit retention update")
	}

	if err := s.runInTx(ctx, func(txStore APIStore) error {
		if err := txStore.UpdateProjectSettings(ctx, scope, patch); err != nil {
			return err
		}
		return record.Append(ctx, txStore, audit)
	}); err != nil {
		return internalError("failed to update retention", err)
	}
	return nil
}

// auditRetentionPatch is the settings change for a retention of days, zero to
// keep every entry. The stored day count survives a switch to keeping every
// entry.
func auditRetentionPatch(days int) domain.ProjectSettingsPatch {
	forever := days == 0
	patch := domain.ProjectSettingsPatch{RetentionRecordForever: &forever}
	if !forever {
		patch.RetentionRecordDays = &days
	}
	return patch
}
