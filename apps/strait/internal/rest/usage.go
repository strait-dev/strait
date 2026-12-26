package rest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/insights"
	"strait/internal/store"
	"strait/internal/usage"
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
		return huma.Error403Forbidden("cannot determine caller organization from project context")
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return internalError("failed to check organization access", fmt.Errorf("resolve active project org: %w", err))
	}
	project, err := s.projectStore().GetProject(ctx, scope)
	if err != nil && !errors.Is(err, store.ErrProjectNotFound) {
		return internalError("failed to check organization access", fmt.Errorf("resolve active project org: %w", err))
	}
	if project == nil || project.OrgID != orgID {
		slog.Warn("org access refused", fieldProjectID, projectID)
		return huma.Error403Forbidden("organization_id does not match the caller's organization")
	}
	return nil
}

func (s *Server) checkUsageOrg(ctx context.Context, orgID string) error {
	if orgID == "" {
		return huma.Error400BadRequest("organization_id is required")
	}
	if err := s.validateCallerOrgAccess(ctx, orgID); err != nil {
		return err
	}
	return s.requireInternalProjectInOrg(ctx, orgID)
}

func requireOrgScopedWrite(ctx context.Context, orgID string) error {
	if isInternalCaller(ctx) || scopesFromContext(ctx) == nil {
		return nil
	}
	if environmentIDFromContext(ctx) != "" {
		return huma.Error403Forbidden("organization settings require a key bound to no environment")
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
	if environmentIDFromContext(ctx) != "" {
		return huma.Error403Forbidden("reading across an organization requires a key bound to no environment")
	}
	if callerOrg := orgIDFromContext(ctx); callerOrg == "" || callerOrg != orgID {
		return huma.Error403Forbidden("org-scoped read requires authentication bound to the target organization")
	}
	return nil
}

// admitOrgUsageRead lets in the internal secret, a key of the organization that is bound to no environment, and a
// person who is an owner or admin of it. The project a person acts in, if any, must be one of the organization, as for
// its cost budgets.
func (s *Server) admitOrgUsageRead(ctx context.Context, orgID string) error {
	if actor := accessActor(ctx); actor.Kind == access.KindUser && orgID != "" {
		return s.admitOrgUsagePerson(ctx, actor, orgID, domain.PermissionUsageRead)
	}
	if err := s.checkUsageOrg(ctx, orgID); err != nil {
		return err
	}
	return requireOrgScopedRead(ctx, orgID)
}

// admitOrgUsageWrite is admitOrgUsageRead for a change.
func (s *Server) admitOrgUsageWrite(ctx context.Context, orgID string) error {
	if actor := accessActor(ctx); actor.Kind == access.KindUser && orgID != "" {
		return s.admitOrgUsagePerson(ctx, actor, orgID, domain.PermissionUsageWrite)
	}
	if err := s.checkUsageOrg(ctx, orgID); err != nil {
		return err
	}
	return requireOrgScopedWrite(ctx, orgID)
}

func (s *Server) admitOrgUsagePerson(ctx context.Context, actor access.Actor, orgID, permission string) error {
	if err := s.requireOrgManager(ctx, actor, orgID, permission); err != nil {
		return err
	}
	org, err := s.requestOrgScope(ctx, orgID)
	if err != nil {
		return err
	}
	return requireCallerProjectInOrg(ctx, org)
}

// organizationReadContext is for the cost reads that add up every project of one
// organization. Call it only after admitOrgUsageRead has passed.
func organizationReadContext(ctx context.Context) context.Context {
	return store.PlatformContext(ctx, store.PlatformOrganization)
}

const maxUsageFilenameOrgChars = 64

// usageExportFilename keeps the org id out of the header grammar: only safe
// filename characters survive, and the result is bounded.
func usageExportFilename(orgID string) string {
	var safe strings.Builder
	for _, r := range orgID {
		if safe.Len() >= maxUsageFilenameOrgChars {
			break
		}
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			safe.WriteRune(r)
		default:
			safe.WriteByte('_')
		}
	}
	if safe.Len() == 0 {
		return "usage_export.csv"
	}
	return "usage_" + safe.String() + ".csv"
}

const maxUsageDateRange = 370 * 24 * time.Hour

func parseDateRangeTyped(fromStr, toStr string) (start, end time.Time, err error) {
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
	OrgID string `path:"organization_id"`
	From  string `query:"from"`
	To    string `query:"to"`
}
type GetUsageHistoryOutput struct{ Body Page[usage.CostHistoryEntry] }

func (s *Server) handleGetUsageHistory(ctx context.Context, input *GetUsageHistoryInput) (*GetUsageHistoryOutput, error) {
	orgID := input.OrgID
	if err := s.admitOrgUsageRead(ctx, orgID); err != nil {
		return nil, err
	}
	if s.costService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	from, to, err := parseDateRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	history, histErr := s.costService.GetCostHistory(organizationReadContext(ctx), orgID, from, to)
	if histErr != nil {
		return nil, internalError("failed to get usage history", histErr)
	}
	return &GetUsageHistoryOutput{Body: wholeList(history)}, nil
}

type GetProjectCostsInput struct {
	OrgID string `path:"organization_id"`
	From  string `query:"from"`
	To    string `query:"to"`
}
type GetProjectCostsOutput struct{ Body Page[usage.ProjectCostEntry] }

func (s *Server) handleGetProjectCosts(ctx context.Context, input *GetProjectCostsInput) (*GetProjectCostsOutput, error) {
	orgID := input.OrgID
	if err := s.admitOrgUsageRead(ctx, orgID); err != nil {
		return nil, err
	}
	if s.costService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	from, to, err := parseDateRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	costs, cErr := s.costService.GetProjectCosts(organizationReadContext(ctx), orgID, from, to)
	if cErr != nil {
		return nil, internalError("failed to get project costs", cErr)
	}
	return &GetProjectCostsOutput{Body: wholeList(costs)}, nil
}

type ExportUsageInput struct {
	OrgID  string `path:"organization_id"`
	From   string `query:"from"`
	To     string `query:"to"`
	Format string `query:"format" enum:"csv" doc:"csv when it is not given"`
}

// ExportUsageOutput uses any Body because the handler writes raw CSV bytes
// directly to the response writer. A nil return signals the response was already written.
type ExportUsageOutput struct {
	Body any
}

func (s *Server) handleExportUsage(ctx context.Context, input *ExportUsageInput) (*ExportUsageOutput, error) {
	orgID := input.OrgID
	if err := s.admitOrgUsageRead(ctx, orgID); err != nil {
		return nil, err
	}
	if s.costService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	from, to, err := parseDateRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	format := input.Format
	if format == "" {
		format = wordCSV
	}

	// Retrieve the raw response writer for binary output.
	w := responseWriterFromContext(ctx)
	if w == nil {
		return nil, huma.Error500InternalServerError("internal error")
	}

	switch format {
	case wordCSV:
		csvData, csvErr := s.costService.ExportCostCSV(organizationReadContext(ctx), orgID, from, to)
		if csvErr != nil {
			if errors.Is(csvErr, usage.ErrUsageExportTooLarge) {
				return nil, huma.Error413RequestEntityTooLarge(csvErr.Error())
			}
			return nil, internalError("failed to export usage", csvErr)
		}
		w.Header().Set("Content-Type", mediaTypeCSV)
		w.Header().Set("Content-Disposition", "attachment; filename="+usageExportFilename(orgID))
		w.WriteHeader(http.StatusOK)
		w.Write(csvData) //nolint:errcheck,gosec // The response is committed; a failed write means the client left.
	default:
		return nil, huma.Error400BadRequest("unsupported format, use csv")
	}

	s.emitAuditEvent(s.usageExportAuditContext(ctx, orgID), domain.AuditActionUsageExported, "usage", orgID, map[string]any{
		fieldFormat: format,
		fieldFrom:   input.From,
		"to":        input.To,
	})

	// Return nil to signal that the response was already written.
	return noBody[ExportUsageOutput]()
}

// usageExportAuditContext records the export in the caller's project, or in one of the organization when they name none.
func (s *Server) usageExportAuditContext(ctx context.Context, orgID string) context.Context {
	if projectIDFromContext(ctx) != "" {
		return ctx
	}
	org, err := s.requestOrgScope(ctx, orgID)
	if err != nil {
		slog.ErrorContext(ctx, "usage export has no project to be recorded in", fieldError, err)
	}
	return auditContextWithProject(ctx, auditProjectInOrg(ctx, org))
}

type GetAnomalyAlertsInput struct {
	OrgID string `path:"organization_id"`
}
type GetAnomalyAlertsOutput struct{ Body Page[insights.AnomalyAlert] }

func (s *Server) handleGetAnomalyAlerts(ctx context.Context, input *GetAnomalyAlertsInput) (*GetAnomalyAlertsOutput, error) {
	orgID := input.OrgID
	if err := s.admitOrgUsageRead(ctx, orgID); err != nil {
		return nil, err
	}
	if s.anomalyService == nil {
		return nil, huma.Error501NotImplemented("anomaly service not configured")
	}
	alerts, aErr := s.anomalyService.DetectAnomalies(organizationReadContext(ctx), orgID)
	if aErr != nil {
		return nil, internalError("failed to detect anomalies", aErr)
	}
	return &GetAnomalyAlertsOutput{Body: wholeList(alerts)}, nil
}

type GetAnomalyConfigInput struct {
	OrgID string `path:"organization_id"`
}
type GetAnomalyConfigOutput struct {
	Body *insights.AnomalyConfigResponse
}

func (s *Server) handleGetAnomalyConfig(ctx context.Context, input *GetAnomalyConfigInput) (*GetAnomalyConfigOutput, error) {
	orgID := input.OrgID
	if err := s.admitOrgUsageRead(ctx, orgID); err != nil {
		return nil, err
	}
	if s.anomalyService == nil {
		return nil, huma.Error501NotImplemented("anomaly service not configured")
	}
	cfg, cErr := s.anomalyService.GetAnomalyConfig(ctx, orgID)
	if cErr != nil {
		return nil, internalError("failed to get anomaly config", cErr)
	}
	return &GetAnomalyConfigOutput{Body: cfg}, nil
}

type updateAnomalyConfigRequest struct {
	Warning   *float64 `json:"warning_threshold,omitempty" patch:"set"`
	Critical  *float64 `json:"critical_threshold,omitempty" patch:"set"`
	MinAmount *int64   `json:"min_amount_microusd,omitempty" minimum:"0" maximum:"1000000000000" doc:"What a day's amount must reach to raise an alert, in micro-dollars. Zero means no floor. Omit it to keep the current value; the default is 1000000 ($1)."`
}
type UpdateAnomalyConfigInput struct {
	OrgID string `path:"organization_id"`
	Body  updateAnomalyConfigRequest
}

func (s *Server) handleUpdateAnomalyConfig(ctx context.Context, input *UpdateAnomalyConfigInput) (*GetAnomalyConfigOutput, error) {
	if s.anomalyService == nil {
		return nil, huma.Error501NotImplemented("anomaly service not configured")
	}
	orgID := input.OrgID
	if err := s.admitOrgUsageWrite(ctx, orgID); err != nil {
		return nil, err
	}
	// The change is recorded in the project the caller acts in. A key's project
	// is its own; that of a person or of the management secret must be one of the
	// organization's.
	auditProject := projectIDFromContext(ctx)
	if isInternalCaller(ctx) || accessActor(ctx).Kind == access.KindUser {
		org, err := s.requestOrgScope(ctx, orgID)
		if err != nil {
			return nil, err
		}
		if err := requireCallerProjectInOrg(ctx, org); err != nil {
			return nil, err
		}
		auditProject = auditProjectInOrg(ctx, org)
	}
	current, err := s.anomalyService.GetAnomalyConfig(ctx, orgID)
	if err != nil {
		return nil, internalError("failed to get anomaly config", err)
	}
	warning := lo.FromPtrOr(input.Body.Warning, current.WarningThreshold)
	critical := lo.FromPtrOr(input.Body.Critical, current.CriticalThreshold)
	details := map[string]any{
		"warning_threshold":  warning,
		"critical_threshold": critical,
	}
	if input.Body.MinAmount != nil {
		details["min_amount_microusd"] = *input.Body.MinAmount
	}
	err = changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		return []auditEntry{{action: domain.AuditActionAnomalyConfigUpdated, resource: "org", id: &orgID, project: auditProject, details: details}},
			s.anomalyService.SetAnomalyConfig(ctx, orgID, warning, critical, input.Body.MinAmount)
	})
	if err != nil {
		if errors.Is(err, insights.ErrAnomalyConfigInvalid) {
			return nil, huma.Error400BadRequest(strings.TrimPrefix(err.Error(), insights.ErrAnomalyConfigInvalid.Error()+": "))
		}
		return nil, internalError("failed to update anomaly config", err)
	}
	return s.handleGetAnomalyConfig(ctx, &GetAnomalyConfigInput{OrgID: orgID})
}
