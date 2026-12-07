package api

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
)

// ProjectPreferences is the free-form part of project settings.
type ProjectPreferences struct {
	Description string `json:"description,omitempty"`
}

// ProjectSettingsResponse is a project's settings.
type ProjectSettingsResponse struct {
	ProjectID               string             `json:"project_id"`
	MaxKeyLifetimeDays      int                `json:"max_key_lifetime_days"`
	Timezone                string             `json:"timezone"`
	RetentionRunsDays       int                `json:"retention_runs_days"`
	RetentionDeadLetterDays int                `json:"retention_dead_letter_days"`
	RetentionRecordDays     int                `json:"retention_record_days"`
	RetentionRecordForever  bool               `json:"retention_record_forever"`
	MinScheduleIntervalSecs int                `json:"min_schedule_interval_secs"`
	Preferences             ProjectPreferences `json:"preferences"`

	MaxReportedCostPerRunMicroUSD int64 `json:"max_reported_cost_per_run_microusd" doc:"The most one run may report to have spent, in millionths of a US dollar."`
}

// UpdateProjectSettingsRequest changes the settings it names.
type UpdateProjectSettingsRequest struct {
	MaxKeyLifetimeDays      *int                `json:"max_key_lifetime_days,omitempty"`
	Timezone                *string             `json:"timezone,omitempty"`
	RetentionRunsDays       *int                `json:"retention_runs_days,omitempty"`
	RetentionDeadLetterDays *int                `json:"retention_dead_letter_days,omitempty"`
	RetentionRecordDays     *int                `json:"retention_record_days,omitempty"`
	RetentionRecordForever  *bool               `json:"retention_record_forever,omitempty"`
	MinScheduleIntervalSecs *int                `json:"min_schedule_interval_secs,omitempty"`
	Preferences             *ProjectPreferences `json:"preferences,omitempty"`

	MaxReportedCostPerRunMicroUSD *int64 `json:"max_reported_cost_per_run_microusd,omitempty" doc:"The most one run may report to have spent, in millionths of a US dollar, from 1 to 1000000000000. Defaults to 10000000000 (10,000 US dollars)."`
}

func (r UpdateProjectSettingsRequest) patch() domain.ProjectSettingsPatch {
	patch := domain.ProjectSettingsPatch{
		MaxKeyLifetimeDays:      r.MaxKeyLifetimeDays,
		Timezone:                r.Timezone,
		RetentionRunsDays:       r.RetentionRunsDays,
		RetentionDeadLetterDays: r.RetentionDeadLetterDays,
		RetentionRecordDays:     r.RetentionRecordDays,
		RetentionRecordForever:  r.RetentionRecordForever,
		MinScheduleIntervalSecs: r.MinScheduleIntervalSecs,

		MaxReportedCostPerRunMicroUSD: r.MaxReportedCostPerRunMicroUSD,
	}
	if r.Preferences != nil {
		patch.Preferences = &domain.ProjectPreferences{Description: r.Preferences.Description}
	}
	return patch
}

// GetProjectSettingsInput names the project whose settings are read.
type GetProjectSettingsInput struct {
	ProjectID string `path:"projectID"`
}

// GetProjectSettingsOutput is a project's settings.
type GetProjectSettingsOutput struct{ Body ProjectSettingsResponse }

func (s *Server) projectSettingsScope(ctx context.Context, projectID string) (store.ProjectScope, error) {
	if projectID == "" {
		return store.ProjectScope{}, huma.Error400BadRequest("project_id is required")
	}
	if err := s.validateProjectBelongsToCallerOrg(ctx, projectID); err != nil {
		return store.ProjectScope{}, huma.Error403Forbidden("access denied")
	}
	if err := requireProjectBudgetScope(ctx, projectID); err != nil {
		return store.ProjectScope{}, err
	}
	return requestProjectScope(projectID)
}

func (s *Server) handleGetProjectSettings(ctx context.Context, input *GetProjectSettingsInput) (*GetProjectSettingsOutput, error) {
	scope, err := s.projectSettingsScope(ctx, input.ProjectID)
	if err != nil {
		return nil, err
	}
	settings, err := s.projectService().Settings(ctx, scope)
	if err != nil {
		return nil, projectAPIError(err, "read the settings of")
	}
	return &GetProjectSettingsOutput{Body: ProjectSettingsResponse{
		ProjectID:               input.ProjectID,
		MaxKeyLifetimeDays:      settings.MaxKeyLifetimeDays,
		Timezone:                settings.Timezone,
		RetentionRunsDays:       settings.RetentionRunsDays,
		RetentionDeadLetterDays: settings.RetentionDeadLetterDays,
		RetentionRecordDays:     settings.RetentionRecordDays,
		RetentionRecordForever:  settings.RetentionRecordForever,
		MinScheduleIntervalSecs: settings.MinScheduleIntervalSecs,
		Preferences:             ProjectPreferences{Description: settings.Preferences.Description},

		MaxReportedCostPerRunMicroUSD: settings.MaxReportedCostPerRunMicroUSD,
	}}, nil
}

// UpdateProjectSettingsInput is the typed input for changing settings.
type UpdateProjectSettingsInput struct {
	ProjectID string `path:"projectID"`
	Body      UpdateProjectSettingsRequest
}

// UpdateProjectSettingsOutput is the settings after the change.
type UpdateProjectSettingsOutput struct{ Body ProjectSettingsResponse }

func (s *Server) handleUpdateProjectSettings(ctx context.Context, input *UpdateProjectSettingsInput) (*UpdateProjectSettingsOutput, error) {
	if err := requireProjectWideScope(ctx, "project settings"); err != nil {
		return nil, err
	}
	scope, err := s.projectSettingsScope(ctx, input.ProjectID)
	if err != nil {
		return nil, err
	}
	if patch := input.Body.patch(); !patch.Empty() {
		if err := s.projectService().RequireWritable(ctx, scope); err != nil {
			return nil, projectAPIError(err, "change the settings of")
		}
		if err := s.checkRetentionLimit(input.ProjectID, patch); err != nil {
			return nil, err
		}
		if err := s.projectService().UpdateSettings(ctx, scope, patch); err != nil {
			return nil, projectAPIError(err, "change the settings of")
		}
		if s.quotaCache != nil {
			if quota, err := s.store.GetProjectQuota(ctx, scope); err == nil && quota != nil {
				s.quotaCache.InvalidateWithVersionContext(ctx, input.ProjectID, projectQuotaCacheVersion(quota))
			} else {
				s.quotaCache.InvalidateContext(ctx, input.ProjectID)
			}
		}
	}
	out, err := s.handleGetProjectSettings(ctx, &GetProjectSettingsInput{ProjectID: input.ProjectID})
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(ctx, domain.AuditActionProjectSettingsUpdated, "project_settings", input.ProjectID, map[string]any{
		"changes": input.Body,
	})

	return &UpdateProjectSettingsOutput{Body: out.Body}, nil
}
