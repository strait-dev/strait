package api

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"strait/internal/insights"
	"strait/internal/usage"

	"github.com/danielgtaylor/huma/v2"
)

// The interfaces below are the limit seams of the API. Each one guards a single
// create or admission path and is optional: a nil seam admits everything, so a
// server built without limits behaves as an unlimited one.
//
// A seam returns nil to admit the call. Any non-nil error rejects it. An error
// that is already a Huma status error (huma.StatusError) is returned to the
// caller unchanged; any other error is logged and answered as a 500 so the
// internals of a limit store never reach the client.

// ProjectCreateLimit decides whether an organization may create another project.
type ProjectCreateLimit interface {
	CheckProjectCreate(ctx context.Context, orgID string) error
}

// MemberAssignLimit decides whether a project may take on another member role
// assignment.
type MemberAssignLimit interface {
	CheckMemberAssign(ctx context.Context, projectID string) error
}

// DispatchPriorityLimit decides whether a project may dispatch runs at the
// requested priority. It is only consulted for priorities above zero.
type DispatchPriorityLimit interface {
	CheckDispatchPriority(ctx context.Context, projectID string, priority int) error
}

// limitSeamError maps an error returned by a limit seam to the error the caller
// sees. check names the seam for the log line.
func limitSeamError(check string, err error) error {
	var statusErr huma.StatusError
	if errors.As(err, &statusErr) {
		return err
	}
	if usageErr := usageAPIError(err); usageErr != nil {
		return usageErr
	}
	slog.Error("limit check failed", "check", check, "error", err)
	return huma.Error500InternalServerError("limit check failed")
}

// CostService reads run cost history, per-project cost allocation, and the CSV
// export, and reads and writes project budgets. It is implemented by
// usage.CostService.
type CostService interface {
	GetCostHistory(ctx context.Context, orgID string, from, to time.Time) ([]usage.CostHistoryEntry, error)
	GetProjectCosts(ctx context.Context, orgID string, from, to time.Time) ([]usage.ProjectCostEntry, error)
	ExportCostCSV(ctx context.Context, orgID string, from, to time.Time) ([]byte, error)
	GetProjectBudget(ctx context.Context, projectID string) (*usage.ProjectBudgetResponse, error)
	SetProjectBudget(ctx context.Context, projectID string, budgetMicro int64, action string) error
}

// AnomalyService detects cost spikes and reads and writes an organization's
// thresholds. It is implemented by insights.Service.
type AnomalyService interface {
	DetectAnomalies(ctx context.Context, orgID string) ([]insights.AnomalyAlert, error)
	GetAnomalyConfig(ctx context.Context, orgID string) (*insights.AnomalyConfigResponse, error)
	SetAnomalyConfig(ctx context.Context, orgID string, warning, critical float64) error
}
