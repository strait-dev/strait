package rest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"
	otelattr "go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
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
	s.metrics.TriggerAdmissionGuard.Add(ctx, 1, otelmetric.WithAttributes(otelattr.String(fieldPath, path)))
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
		return newTriggerLimit429After("project daily cost budget exceeded", secondsToNextDay(time.Now(), projectQuota.Timezone))
	default:
		return internalError("failed to evaluate daily cost budget", fmt.Errorf("project %s: %w", projectID, err))
	}
}

// triggerLimitFallbackRetryAfterSeconds is the Retry-After hint surfaced
// on the sentinel-error code path (errTriggerProjectQueuedQuotaExceeded,
// errTriggerProjectExecutingQuotaExceeded, errTriggerJobRateLimitExceeded).
// It is a static fallback: callers that want a precise back-off should
// inspect the structured rate-limit metadata on the response detail
// string ("retry_after_seconds=<n>"), which is set by per-job and
// per-project limiters at the call site.
//
// 5s is long enough for callers to back off without piling on, short
// enough that legitimately throttled traffic recovers quickly when
// capacity frees up. The daily cost budget resets at midnight, so its
// refusal carries the time until then: see checkTriggerDailyCostBudget.
const triggerLimitFallbackRetryAfterSeconds = 5

func (s *Server) triggerLimitAPIError(err error, fallback string) error {
	return triggerLimitAPIErrorWithDatabaseAdmission(err, fallback, s.databaseAdmission429Enabled())
}

func triggerLimitAPIErrorWithDatabaseAdmission(err error, fallback string, databaseAdmission429Enabled bool) error {
	if _, ok := errors.AsType[huma.StatusError](err); ok {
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
			return internalError(fallback, err)
		}
		return newDatabaseAdmission429()
	default:
		return internalError(fallback, err)
	}
}

func newTriggerLimit429(msg string) error {
	return newTriggerLimit429After(msg, triggerLimitFallbackRetryAfterSeconds)
}

func newTriggerLimit429After(msg string, seconds int) error {
	retryAfter := strconv.Itoa(seconds)
	return &typedAPIError{
		status: http.StatusTooManyRequests,
		apiError: APIError{
			Code:    ErrorCodeRateLimited,
			Message: msg,
			Details: []string{"retry_after_seconds=" + retryAfter},
		},
		headers: map[string]string{
			headerRetryAfter: retryAfter,
		},
	}
}

// secondsToNextDay is the time from now to the next midnight in timezone, rounded up. The daily cost budget
// counts the cost of one such day. The database already refused a timezone it does not know.
func secondsToNextDay(now time.Time, timezone string) int {
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		loc = time.UTC
	}
	local := now.In(loc)
	midnight := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 0, 0, loc)
	return max(1, int(math.Ceil(midnight.Sub(now).Seconds())))
}
