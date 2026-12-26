package rest

import (
	"context"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

// ProjectPreferences is the free-form part of project settings.
type ProjectPreferences struct {
	Description string `json:"description,omitempty"`
}

// ProjectSettingsResponse is a project's settings.
type ProjectSettingsResponse struct {
	ProjectID                  string             `json:"project_id"`
	MaxKeyLifetimeDays         int                `json:"max_key_lifetime_days"`
	Timezone                   string             `json:"timezone"`
	RetentionRunsDays          int                `json:"retention_runs_days"`
	RetentionDeadLetterDays    int                `json:"retention_dead_letter_days"`
	RetentionEventsDays        int                `json:"retention_events_days" doc:"Days an inbound event is kept"`
	RetentionRecordDays        int                `json:"retention_record_days"`
	RetentionRecordForever     bool               `json:"retention_record_forever"`
	MinScheduleIntervalSecs    int                `json:"min_schedule_interval_secs"`
	MaxChildRuns               int                `json:"max_child_runs" doc:"Most runs one run may spawn or continue into"`
	MaxLineageDepth            int                `json:"max_lineage_depth" doc:"How far below the first run of its chain a run may be created"`
	WorkflowMaxSteps           int                `json:"workflow_max_steps" doc:"Most steps one workflow run may save"`
	WorkflowMaxBranches        int                `json:"workflow_max_branches" doc:"Most branches of one parallel or select of a workflow"`
	WorkflowCleanupTimeoutSecs int                `json:"workflow_cleanup_timeout_secs" doc:"How long the cleanups of one workflow run may take"`
	HiddenFields               []string           `json:"hidden_fields" nullable:"false" doc:"Fields whose values a debug bundle shows only as a hash"`
	Preferences                ProjectPreferences `json:"preferences"`

	MaxReportedCostPerRunMicroUSD int64 `json:"max_reported_cost_per_run_microusd" doc:"The most one run may report to have spent, in millionths of a US dollar."`
}

// UpdateProjectSettingsRequest changes the settings it names.
type UpdateProjectSettingsRequest struct {
	MaxKeyLifetimeDays         *int                `json:"max_key_lifetime_days,omitempty"`
	Timezone                   *string             `json:"timezone,omitempty" patch:"set"`
	RetentionRunsDays          *int                `json:"retention_runs_days,omitempty"`
	RetentionDeadLetterDays    *int                `json:"retention_dead_letter_days,omitempty"`
	RetentionEventsDays        *int                `json:"retention_events_days,omitempty" doc:"7 to 30. Defaults to 30"`
	RetentionRecordDays        *int                `json:"retention_record_days,omitempty"`
	RetentionRecordForever     *bool               `json:"retention_record_forever,omitempty"`
	MinScheduleIntervalSecs    *int                `json:"min_schedule_interval_secs,omitempty"`
	MaxChildRuns               *int                `json:"max_child_runs,omitempty" doc:"1 to 10000. Defaults to 1000"`
	MaxLineageDepth            *int                `json:"max_lineage_depth,omitempty" doc:"1 to 50. Defaults to 10"`
	WorkflowMaxSteps           *int                `json:"workflow_max_steps,omitempty" doc:"1 to 10000. Defaults to 1000"`
	WorkflowMaxBranches        *int                `json:"workflow_max_branches,omitempty" doc:"1 to 1000. Defaults to 200"`
	WorkflowCleanupTimeoutSecs *int                `json:"workflow_cleanup_timeout_secs,omitempty" doc:"60 to 3600. Defaults to 300"`
	HiddenFields               *[]string           `json:"hidden_fields,omitempty" doc:"Fields whose values a debug bundle shows only as a hash, each a path of object keys such as customer.email. At most 64, none by default. Replaces the list"`
	Preferences                *ProjectPreferences `json:"preferences,omitempty"`

	MaxReportedCostPerRunMicroUSD *int64 `json:"max_reported_cost_per_run_microusd,omitempty" doc:"The most one run may report to have spent, in millionths of a US dollar, from 1 to 1000000000000. Defaults to 10000000000 (10,000 US dollars)."`
}

func (r UpdateProjectSettingsRequest) patch() domain.ProjectSettingsPatch {
	patch := domain.ProjectSettingsPatch{
		MaxKeyLifetimeDays:      r.MaxKeyLifetimeDays,
		Timezone:                r.Timezone,
		RetentionRunsDays:       r.RetentionRunsDays,
		RetentionDeadLetterDays: r.RetentionDeadLetterDays,
		RetentionEventsDays:     r.RetentionEventsDays,
		RetentionRecordDays:     r.RetentionRecordDays,
		RetentionRecordForever:  r.RetentionRecordForever,
		MinScheduleIntervalSecs: r.MinScheduleIntervalSecs,

		MaxReportedCostPerRunMicroUSD: r.MaxReportedCostPerRunMicroUSD,
		MaxChildRuns:                  r.MaxChildRuns,
		MaxLineageDepth:               r.MaxLineageDepth,
		WorkflowMaxSteps:              r.WorkflowMaxSteps,
		WorkflowMaxBranches:           r.WorkflowMaxBranches,
		WorkflowCleanupTimeoutSecs:    r.WorkflowCleanupTimeoutSecs,
		HiddenFields:                  r.HiddenFields,
	}
	if r.Preferences != nil {
		patch.Preferences = &domain.ProjectPreferences{Description: r.Preferences.Description}
	}
	return patch
}

// GetProjectSettingsInput is empty: the settings are those of the caller's project.
type GetProjectSettingsInput struct{}

// GetProjectSettingsOutput is a project's settings.
type GetProjectSettingsOutput struct{ Body ProjectSettingsResponse }

func (s *Server) handleGetProjectSettings(ctx context.Context, _ *GetProjectSettingsInput) (*GetProjectSettingsOutput, error) {
	projectID := projectIDFromContext(ctx)
	scope, err := s.projectPathScope(ctx, access.ProjectSettingsRead, projectID)
	if err != nil {
		return nil, err
	}
	settings, err := s.projectService().Settings(ctx, scope)
	if err != nil {
		return nil, projectAPIError(err, "read the settings of")
	}
	return &GetProjectSettingsOutput{Body: ProjectSettingsResponse{
		ProjectID:                  projectID,
		MaxKeyLifetimeDays:         settings.MaxKeyLifetimeDays,
		Timezone:                   settings.Timezone,
		RetentionRunsDays:          settings.RetentionRunsDays,
		RetentionDeadLetterDays:    settings.RetentionDeadLetterDays,
		RetentionEventsDays:        settings.RetentionEventsDays,
		RetentionRecordDays:        settings.RetentionRecordDays,
		RetentionRecordForever:     settings.RetentionRecordForever,
		MinScheduleIntervalSecs:    settings.MinScheduleIntervalSecs,
		MaxChildRuns:               settings.MaxChildRuns,
		MaxLineageDepth:            settings.MaxLineageDepth,
		WorkflowMaxSteps:           settings.WorkflowMaxSteps,
		WorkflowMaxBranches:        settings.WorkflowMaxBranches,
		WorkflowCleanupTimeoutSecs: settings.WorkflowCleanupTimeoutSecs,
		HiddenFields:               append([]string{}, settings.HiddenFields...),
		Preferences:                ProjectPreferences{Description: settings.Preferences.Description},

		MaxReportedCostPerRunMicroUSD: settings.MaxReportedCostPerRunMicroUSD,
	}}, nil
}

// UpdateProjectSettingsInput is the typed input for changing settings.
type UpdateProjectSettingsInput struct {
	Body UpdateProjectSettingsRequest
}

// UpdateProjectSettingsOutput is the settings after the change.
type UpdateProjectSettingsOutput struct{ Body ProjectSettingsResponse }

func (s *Server) handleUpdateProjectSettings(ctx context.Context, input *UpdateProjectSettingsInput) (*UpdateProjectSettingsOutput, error) {
	projectID := projectIDFromContext(ctx)
	scope, err := s.projectPathScope(ctx, access.ProjectSettingsWrite, projectID)
	if err != nil {
		return nil, err
	}
	if patch := input.Body.patch(); !patch.Empty() {
		if err := s.applyProjectSettings(ctx, scope, projectID, patch); err != nil {
			return nil, err
		}
	}
	out, err := s.handleGetProjectSettings(ctx, &GetProjectSettingsInput{})
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(ctx, domain.AuditActionProjectSettingsUpdated, "project_settings", projectID, map[string]any{
		fieldChanges: input.Body,
	})

	return &UpdateProjectSettingsOutput{Body: out.Body}, nil
}

// applyProjectSettings writes a change of settings and drops the cached quota it
// changes.
func (s *Server) applyProjectSettings(ctx context.Context, scope store.ProjectScope, projectID string, patch domain.ProjectSettingsPatch) error {
	if err := s.projectService().RequireWritable(ctx, scope); err != nil {
		return projectAPIError(err, "change the settings of")
	}
	if err := s.checkRetentionLimit(projectID, patch); err != nil {
		return err
	}
	if err := s.projectService().UpdateSettings(ctx, scope, patch); err != nil {
		return projectAPIError(err, "change the settings of")
	}
	if s.quotaCache == nil {
		return nil
	}
	if quota, err := s.projectStore().GetProjectQuota(ctx, scope); err == nil && quota != nil {
		s.quotaCache.InvalidateWithVersionContext(ctx, projectID, projectQuotaCacheVersion(quota))
	} else {
		s.quotaCache.InvalidateContext(ctx, projectID)
	}
	return nil
}
