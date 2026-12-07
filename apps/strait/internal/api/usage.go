package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"strait/internal/domain"
	"strait/internal/insights"
	"strait/internal/store"
	"strait/internal/usage"

	"github.com/danielgtaylor/huma/v2"
)

// validateCallerOrgAccess checks that orgID is the organization of the caller's
// active project. It fails closed: a missing project context or an unknown
// project is an error. Internal callers (no scopes) skip the check.
func (s *Server) validateCallerOrgAccess(ctx context.Context, orgID string) error {
	if scopesFromContext(ctx) == nil {
		return nil
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return fmt.Errorf("cannot determine caller organization from project context")
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("resolve active project org: %w", err)
	}
	project, err := s.store.GetProject(ctx, scope)
	if err != nil {
		return fmt.Errorf("resolve active project org: %w", err)
	}
	if project == nil || project.OrgID != orgID {
		return fmt.Errorf("org_id does not match the caller's organization")
	}
	return nil
}

func (s *Server) resolveUsageOrgIDTyped(ctx context.Context, orgID string) (string, error) {
	if orgID == "" {
		return "", huma.Error400BadRequest("org_id query parameter is required")
	}
	if err := s.validateCallerOrgAccess(ctx, orgID); err != nil {
		if scopesFromContext(ctx) != nil {
			slog.Error("org access validation failed", "project_id", projectIDFromContext(ctx), "error", err)
		}
		return "", huma.Error403Forbidden(err.Error())
	}
	return orgID, nil
}

func requireOrgScopedWrite(ctx context.Context, orgID string) error {
	if isInternalCaller(ctx) || scopesFromContext(ctx) == nil {
		return nil
	}
	if callerOrg := orgIDFromContext(ctx); callerOrg == "" || callerOrg != orgID {
		return huma.Error403Forbidden("org-scoped mutation requires authentication bound to the target organization")
	}
	return nil
}

func requireOrgScopedRead(ctx context.Context, orgID string) error {
	if isInternalCaller(ctx) || scopesFromContext(ctx) == nil {
		return nil
	}
	if callerOrg := orgIDFromContext(ctx); callerOrg == "" || callerOrg != orgID {
		return huma.Error403Forbidden("org-scoped read requires authentication bound to the target organization")
	}
	return nil
}

func requireProjectBudgetScope(ctx context.Context, targetProjectID string) error {
	if isInternalCaller(ctx) || scopesFromContext(ctx) == nil {
		return nil
	}
	if orgIDFromContext(ctx) != "" {
		return nil
	}
	if projectIDFromContext(ctx) != targetProjectID {
		return huma.Error403Forbidden("project-scoped access is limited to the authenticated project")
	}
	return nil
}

const maxUsageDateRange = 370 * 24 * time.Hour

func parseDateRangeTyped(fromStr, toStr string) (time.Time, time.Time, error) {
	if fromStr == "" || toStr == "" {
		return time.Time{}, time.Time{}, huma.Error400BadRequest("from and to query parameters are required (format: YYYY-MM-DD)")
	}
	from, err := time.Parse("2006-01-02", fromStr)
	if err != nil {
		return time.Time{}, time.Time{}, huma.Error400BadRequest("invalid from date format (expected YYYY-MM-DD)")
	}
	to, err := time.Parse("2006-01-02", toStr)
	if err != nil {
		return time.Time{}, time.Time{}, huma.Error400BadRequest("invalid to date format (expected YYYY-MM-DD)")
	}
	if to.Before(from) {
		return time.Time{}, time.Time{}, huma.Error400BadRequest("to date must be after from date")
	}
	if to.Sub(from) > maxUsageDateRange {
		return time.Time{}, time.Time{}, huma.Error400BadRequest("date range must not exceed 370 days")
	}
	return from, to, nil
}

type GetUsageHistoryInput struct {
	OrgID string `query:"org_id"`
	From  string `query:"from"`
	To    string `query:"to"`
}
type GetUsageHistoryOutput struct{ Body any }

func (s *Server) handleGetUsageHistory(ctx context.Context, input *GetUsageHistoryInput) (*GetUsageHistoryOutput, error) {
	if s.costService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	orgID, err := s.resolveUsageOrgIDTyped(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := requireOrgScopedRead(ctx, orgID); err != nil {
		return nil, err
	}
	from, to, err := parseDateRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	history, histErr := s.costService.GetCostHistory(ctx, orgID, from, to)
	if histErr != nil {
		slog.Error("failed to get usage history", "error", histErr)
		return nil, huma.Error500InternalServerError("failed to get usage history")
	}
	return &GetUsageHistoryOutput{Body: history}, nil
}

type GetProjectCostsInput struct {
	OrgID string `query:"org_id"`
	From  string `query:"from"`
	To    string `query:"to"`
}
type GetProjectCostsOutput struct{ Body any }

func (s *Server) handleGetProjectCosts(ctx context.Context, input *GetProjectCostsInput) (*GetProjectCostsOutput, error) {
	if s.costService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	orgID, err := s.resolveUsageOrgIDTyped(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := requireOrgScopedRead(ctx, orgID); err != nil {
		return nil, err
	}
	from, to, err := parseDateRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	costs, cErr := s.costService.GetProjectCosts(ctx, orgID, from, to)
	if cErr != nil {
		slog.Error("failed to get project costs", "error", cErr)
		return nil, huma.Error500InternalServerError("failed to get project costs")
	}
	return &GetProjectCostsOutput{Body: costs}, nil
}

type ExportUsageInput struct {
	OrgID  string `query:"org_id"`
	From   string `query:"from"`
	To     string `query:"to"`
	Format string `query:"format"`
}

// ExportUsageOutput uses any Body because the handler writes raw CSV bytes
// directly to the response writer. A nil return signals the response was already written.
type ExportUsageOutput struct {
	Body any
}

func (s *Server) handleExportUsage(ctx context.Context, input *ExportUsageInput) (*ExportUsageOutput, error) {
	if s.costService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	orgID, err := s.resolveUsageOrgIDTyped(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := requireOrgScopedRead(ctx, orgID); err != nil {
		return nil, err
	}
	from, to, err := parseDateRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	format := input.Format
	if format == "" {
		format = "csv"
	}

	// Retrieve the raw response writer for binary output.
	w := responseWriterFromContext(ctx)
	if w == nil {
		return nil, huma.Error500InternalServerError("internal error")
	}

	switch format {
	case "csv":
		csvData, csvErr := s.costService.ExportCostCSV(ctx, orgID, from, to)
		if csvErr != nil {
			if errors.Is(csvErr, usage.ErrUsageExportTooLarge) {
				return nil, huma.Error413RequestEntityTooLarge(csvErr.Error())
			}
			slog.Error("failed to export usage", "error", csvErr)
			return nil, huma.Error500InternalServerError("failed to export usage")
		}
		w.Header().Set("Content-Type", "text/csv")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=usage_%s.csv", orgID))
		w.WriteHeader(http.StatusOK)
		w.Write(csvData) //nolint:errcheck,gosec
	default:
		return nil, huma.Error400BadRequest("unsupported format, use csv")
	}

	s.emitAuditEvent(ctx, domain.AuditActionUsageExported, "usage", orgID, map[string]any{
		"format": format,
		"from":   input.From,
		"to":     input.To,
	})

	// Return nil to signal that the response was already written.
	return nil, nil
}

type GetAnomalyAlertsInput struct {
	OrgID string `query:"org_id"`
}
type GetAnomalyAlertsOutput struct{ Body []insights.AnomalyAlert }

func (s *Server) handleGetAnomalyAlerts(ctx context.Context, input *GetAnomalyAlertsInput) (*GetAnomalyAlertsOutput, error) {
	if s.anomalyService == nil {
		return nil, huma.Error501NotImplemented("anomaly service not configured")
	}
	orgID, err := s.resolveUsageOrgIDTyped(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := requireOrgScopedRead(ctx, orgID); err != nil {
		return nil, err
	}
	alerts, aErr := s.anomalyService.DetectAnomalies(ctx, orgID)
	if aErr != nil {
		slog.Error("failed to detect anomalies", "error", aErr)
		return nil, huma.Error500InternalServerError("failed to detect anomalies")
	}
	if alerts == nil {
		alerts = []insights.AnomalyAlert{}
	}
	return &GetAnomalyAlertsOutput{Body: alerts}, nil
}

type GetProjectBudgetInput struct {
	ProjectID string `query:"project_id"`
}
type GetProjectBudgetOutput struct{ Body any }

func (s *Server) handleGetProjectBudget(ctx context.Context, input *GetProjectBudgetInput) (*GetProjectBudgetOutput, error) {
	if s.costService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	if input.ProjectID == "" {
		return nil, huma.Error400BadRequest("project_id query parameter is required")
	}
	if err := s.validateProjectBelongsToCallerOrg(ctx, input.ProjectID); err != nil {
		return nil, huma.Error403Forbidden("access denied")
	}
	if err := requireProjectBudgetScope(ctx, input.ProjectID); err != nil {
		return nil, err
	}
	budget, bErr := s.costService.GetProjectBudget(ctx, input.ProjectID)
	if bErr != nil {
		slog.Error("failed to get project budget", "error", bErr)
		return nil, huma.Error500InternalServerError("failed to get project budget")
	}
	return &GetProjectBudgetOutput{Body: budget}, nil
}

type updateProjectBudgetRequest struct {
	ProjectID   string `json:"project_id"`
	BudgetMicro int64  `json:"budget_microusd"`
	Action      string `json:"action"`
}
type UpdateProjectBudgetInput struct{ Body updateProjectBudgetRequest }
type UpdateProjectBudgetOutput struct{ Body map[string]string }

func (s *Server) handleUpdateProjectBudget(ctx context.Context, input *UpdateProjectBudgetInput) (*UpdateProjectBudgetOutput, error) {
	if s.costService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	req := input.Body
	if req.ProjectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if err := s.validateProjectBelongsToCallerOrg(ctx, req.ProjectID); err != nil {
		return nil, huma.Error403Forbidden("access denied")
	}
	if err := requireProjectBudgetScope(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := s.costService.SetProjectBudget(ctx, req.ProjectID, req.BudgetMicro, req.Action); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	s.emitAuditEvent(ctx, domain.AuditActionProjectBudgetUpdated, "project", req.ProjectID, map[string]any{
		"budget_microusd": req.BudgetMicro,
		"action":          req.Action,
	})
	return &UpdateProjectBudgetOutput{Body: map[string]string{"status": "updated"}}, nil
}

type GetAnomalyConfigInput struct {
	OrgID string `query:"org_id"`
}
type GetAnomalyConfigOutput struct{ Body any }

func (s *Server) handleGetAnomalyConfig(ctx context.Context, input *GetAnomalyConfigInput) (*GetAnomalyConfigOutput, error) {
	if s.anomalyService == nil {
		return nil, huma.Error501NotImplemented("anomaly service not configured")
	}
	orgID, err := s.resolveUsageOrgIDTyped(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := requireOrgScopedRead(ctx, orgID); err != nil {
		return nil, err
	}
	cfg, cErr := s.anomalyService.GetAnomalyConfig(ctx, orgID)
	if cErr != nil {
		slog.Error("failed to get anomaly config", "error", cErr)
		return nil, huma.Error500InternalServerError("failed to get anomaly config")
	}
	return &GetAnomalyConfigOutput{Body: cfg}, nil
}

type updateAnomalyConfigRequest struct {
	Warning  float64 `json:"warning_threshold"`
	Critical float64 `json:"critical_threshold"`
}
type UpdateAnomalyConfigInput struct {
	OrgID string `query:"org_id"`
	Body  updateAnomalyConfigRequest
}
type UpdateAnomalyConfigOutput struct{ Body map[string]string }

func (s *Server) handleUpdateAnomalyConfig(ctx context.Context, input *UpdateAnomalyConfigInput) (*UpdateAnomalyConfigOutput, error) {
	if s.anomalyService == nil {
		return nil, huma.Error501NotImplemented("anomaly service not configured")
	}
	orgID, err := s.resolveUsageOrgIDTyped(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := requireOrgScopedWrite(ctx, orgID); err != nil {
		return nil, err
	}
	if err := s.anomalyService.SetAnomalyConfig(ctx, orgID, input.Body.Warning, input.Body.Critical); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	s.emitAuditEvent(ctx, domain.AuditActionAnomalyConfigUpdated, "org", orgID, map[string]any{
		"warning_threshold":  input.Body.Warning,
		"critical_threshold": input.Body.Critical,
	})
	return &UpdateAnomalyConfigOutput{Body: map[string]string{"status": "updated"}}, nil
}
