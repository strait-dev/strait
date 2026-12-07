package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
	otelattr "go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
)

// The refusals of trigger admission, as this package names them.
var (
	errTriggerProjectQueuedQuotaExceeded    = runs.ErrQueuedQuota
	errTriggerProjectExecutingQuotaExceeded = runs.ErrExecutingQuota
	errTriggerJobRateLimitExceeded          = runs.ErrJobRateLimit
	errTriggerAdmissionContended            = runs.ErrAdmissionBusy
)

type triggerLimitTransactioner interface {
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
}

// triggerAdmission is the limit check every run this server creates on request
// goes through.
func (s *Server) triggerAdmission() runs.Admission {
	return runs.Admission{Store: s.store, Queue: s.queue, Observe: s.recordTriggerAdmissionGuard}
}

func (s *Server) withTriggerLimitGuard(ctx context.Context, job *domain.Job, quota *store.ProjectQuota, fn func(context.Context, store.DBTX) error) error {
	return s.triggerAdmission().Guard(ctx, job, quota, fn)
}

func (s *Server) recordTriggerAdmissionGuard(ctx context.Context, path string) {
	if s.metrics == nil || s.metrics.TriggerAdmissionGuard == nil {
		return
	}
	s.metrics.TriggerAdmissionGuard.Add(ctx, 1, otelmetric.WithAttributes(otelattr.String("path", path)))
}

func jobHasRateLimit(job *domain.Job) bool {
	return job.RateLimitMax > 0 && job.RateLimitWindowSecs > 0
}

func (s *Server) checkTriggerDispatchPriority(ctx context.Context, projectID string, priority int) error {
	if priority <= 0 || s.priorityLimit == nil {
		return nil
	}
	if err := s.priorityLimit.CheckDispatchPriority(ctx, projectID, priority); err != nil {
		return limitSeamError("dispatch_priority", err)
	}
	return nil
}

func (s *Server) checkTriggerDailyCostBudget(ctx context.Context, projectID string, projectQuota *store.ProjectQuota) error {
	err := s.triggerAdmission().CheckCostBudget(ctx, projectID, projectQuota)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, runs.ErrCostBudget):
		return huma.Error429TooManyRequests("project daily cost budget exceeded")
	default:
		slog.Error("failed to evaluate daily cost budget", "project_id", projectID, "error", err)
		return huma.Error500InternalServerError("failed to evaluate daily cost budget")
	}
}

// triggerLimitFallbackRetryAfterSeconds is the Retry-After hint surfaced
// on the sentinel-error code path (errTriggerProjectQueuedQuotaExceeded,
// errTriggerProjectExecutingQuotaExceeded, errTriggerJobRateLimitExceeded).
// It is a static fallback — callers that want a precise back-off should
// inspect the structured rate-limit metadata on the response detail
// string ("retry_after_seconds=<n>"), which is set by per-job and
// per-project limiters at the call site.
//
// 5s is long enough for callers to back off without piling on, short
// enough that legitimately throttled traffic recovers quickly when
// capacity frees up. Pre-existing huma.StatusError values (e.g. the
// daily-cost-budget 429 that resets at midnight) intentionally bypass
// this constant — see triggerLimitAPIError.
const triggerLimitFallbackRetryAfterSeconds = 5

func triggerLimitAPIError(err error, fallback string) error {
	return triggerLimitAPIErrorWithDatabaseAdmission(err, fallback, true)
}

func (s *Server) triggerLimitAPIError(err error, fallback string) error {
	return triggerLimitAPIErrorWithDatabaseAdmission(err, fallback, s.databaseAdmission429Enabled())
}

func triggerLimitAPIErrorWithDatabaseAdmission(err error, fallback string, databaseAdmission429Enabled bool) error {
	var statusErr huma.StatusError
	if errors.As(err, &statusErr) {
		return err
	}
	switch {
	case errors.Is(err, errTriggerProjectQueuedQuotaExceeded):
		return newTriggerLimit429("project queued quota exceeded")
	case errors.Is(err, errTriggerProjectExecutingQuotaExceeded):
		return newTriggerLimit429("project executing quota exceeded")
	case errors.Is(err, errTriggerJobRateLimitExceeded):
		return newTriggerLimit429("job rate limit exceeded")
	case errors.Is(err, errTriggerAdmissionContended):
		return newTriggerLimit429("trigger admission busy")
	case isRetryableDatabaseAdmissionError(err):
		if !databaseAdmission429Enabled {
			return huma.Error500InternalServerError(fallback)
		}
		return newDatabaseAdmission429()
	default:
		return huma.Error500InternalServerError(fallback)
	}
}

func newTriggerLimit429(msg string) error {
	retryAfter := strconv.Itoa(triggerLimitFallbackRetryAfterSeconds)
	return &typedAPIError{
		status: http.StatusTooManyRequests,
		apiError: APIError{
			Code:    ErrorCodeRateLimited,
			Message: msg,
			Details: []string{"retry_after_seconds=" + retryAfter},
		},
		headers: map[string]string{
			"Retry-After": retryAfter,
		},
	}
}
