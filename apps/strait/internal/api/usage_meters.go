package api

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/usage"

	"github.com/danielgtaylor/huma/v2"
)

// UsageReader reads a project's meters and where it stands against its limits. It is
// implemented by usage.Service.
type UsageReader interface {
	Report(ctx context.Context, projectID string, from, to time.Time) (*usage.Report, error)
	Status(ctx context.Context, projectID string, meter usage.Meter) ([]usage.PeriodStatus, error)
	RESTRateLimit(projectID string, keyPerMinute int64) usage.RateLimit
	PipelineStepLimit(projectID string) (int, bool)
}

// UsageMeterTotal is one meter's total over the window.
type UsageMeterTotal struct {
	Meter  string `json:"meter" doc:"Meter name: runs, turns, actions, compute_cost, token_cost, or reported_cost. reported_cost is what runs reported about their own spend and is never charged for."`
	Unit   string `json:"unit" doc:"Unit of amount. Cost meters are in microusd."`
	Amount int64  `json:"amount"`
}

// UsageDailyAmount is one day's amount for one meter.
type UsageDailyAmount struct {
	Day    string `json:"day" doc:"UTC day, YYYY-MM-DD."`
	Meter  string `json:"meter"`
	Amount int64  `json:"amount"`
}

// UsageLimitStatus is where the project stands against one configured meter limit.
type UsageLimitStatus struct {
	Key       string    `json:"key" doc:"Limit key, such as runs_per_month."`
	Meter     string    `json:"meter"`
	Period    string    `json:"period" doc:"day or month, both UTC."`
	Limit     int64     `json:"limit"`
	Used      int64     `json:"used"`
	Remaining int64     `json:"remaining"`
	ResetAt   time.Time `json:"reset_at"`
}

// UsageMetersResponse is the body of the usage meters read.
type UsageMetersResponse struct {
	ProjectID string             `json:"project_id"`
	From      string             `json:"from" doc:"First UTC day of the window, YYYY-MM-DD."`
	To        string             `json:"to" doc:"Last UTC day of the window, YYYY-MM-DD, inclusive."`
	Meters    []UsageMeterTotal  `json:"meters" doc:"One entry per meter, zero when nothing was recorded."`
	Daily     []UsageDailyAmount `json:"daily"`
	Limits    []UsageLimitStatus `json:"limits" doc:"Configured meter limits and the current period standing. Empty when the project has none."`
}

type GetUsageMetersInput struct {
	ProjectID string `query:"project_id" doc:"Project to read. Must belong to the caller's organization."`
	From      string `query:"from" doc:"First UTC day, YYYY-MM-DD. Defaults to the first day of the current month."`
	To        string `query:"to" doc:"Last UTC day, YYYY-MM-DD, inclusive. Defaults to today."`
}

type GetUsageMetersOutput struct{ Body *UsageMetersResponse }

func (s *Server) handleGetUsageMeters(ctx context.Context, input *GetUsageMetersInput) (*GetUsageMetersOutput, error) {
	if s.usageReader == nil {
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
	from, to, err := usageMetersWindow(input.From, input.To, time.Now().UTC())
	if err != nil {
		return nil, err
	}

	report, err := s.usageReader.Report(ctx, input.ProjectID, from, to.AddDate(0, 0, 1))
	if err != nil {
		return nil, usageReadError("report", err)
	}
	body := &UsageMetersResponse{
		ProjectID: input.ProjectID,
		From:      from.Format(time.DateOnly),
		To:        to.Format(time.DateOnly),
		Meters:    make([]UsageMeterTotal, 0, len(report.Totals)),
		Daily:     make([]UsageDailyAmount, 0, len(report.Daily)),
		Limits:    []UsageLimitStatus{},
	}
	for _, total := range report.Totals {
		body.Meters = append(body.Meters, UsageMeterTotal{Meter: string(total.Meter), Unit: total.Unit, Amount: total.Amount})
	}
	for _, row := range report.Daily {
		body.Daily = append(body.Daily, UsageDailyAmount{Day: row.Day.Format(time.DateOnly), Meter: string(row.Meter), Amount: row.Amount})
	}
	for _, meter := range usage.Meters() {
		statuses, err := s.usageReader.Status(ctx, input.ProjectID, meter)
		if err != nil {
			return nil, usageReadError("status", err)
		}
		for _, st := range statuses {
			body.Limits = append(body.Limits, UsageLimitStatus{
				Key: string(st.Key), Meter: string(meter), Period: string(st.Period),
				Limit: st.Limit, Used: st.Used, Remaining: st.Remaining, ResetAt: st.ResetAt,
			})
		}
	}
	return &GetUsageMetersOutput{Body: body}, nil
}

// usageMetersWindow resolves the optional from and to query values to UTC days. With
// neither set the window is the current month to date.
func usageMetersWindow(fromStr, toStr string, now time.Time) (time.Time, time.Time, error) {
	if fromStr == "" && toStr == "" {
		today := usage.Day(now)
		return time.Date(today.Year(), today.Month(), 1, 0, 0, 0, 0, time.UTC), today, nil
	}
	if fromStr == "" || toStr == "" {
		return time.Time{}, time.Time{}, huma.Error400BadRequest("from and to must be given together (format: YYYY-MM-DD)")
	}
	return parseDateRangeTyped(fromStr, toStr)
}

// usageReadError answers a failed usage read. A store outage is 503 with the stable code;
// anything else is a 500 that does not leak the cause.
func usageReadError(op string, err error) error {
	if mapped := usageAPIError(err); mapped != nil {
		return mapped
	}
	slog.Error("usage meters read failed", "op", op, "error", err)
	return huma.Error500InternalServerError("failed to read usage")
}
