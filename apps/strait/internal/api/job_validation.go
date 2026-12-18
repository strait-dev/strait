package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

const (
	fieldCron                = "cron"
	fieldExecutionWindowCron = "execution_window_cron"
	fieldTimezone            = "timezone"
	fieldPayloadSchema       = "payload_schema"
	fieldResultSchema        = "result_schema"
)

// checkJobSchedule checks when a job runs: its schedule, its execution window and the time zone
// both are read in. The scheduler skips a schedule whose time zone does not load, so it is refused
// here instead.
func checkJobSchedule(cron, windowCron, timezone string) error {
	if cron != "" {
		if err := domain.CheckJobCron(cron); err != nil {
			return fieldRefused(fieldCron, err)
		}
		if err := checkScheduleInterval(cron); err != nil {
			return fieldRefused(fieldCron, err)
		}
	}
	if windowCron != "" {
		if err := domain.CheckJobCron(windowCron); err != nil {
			return fieldRefused(fieldExecutionWindowCron, err)
		}
	}
	if err := domain.CheckTimezone(timezone); err != nil {
		return fieldRefused(fieldTimezone, err)
	}
	return nil
}

func checkJobSchemas(payload, result json.RawMessage) error {
	if err := domain.CheckPayloadSchema(payload); err != nil {
		return fieldRefused(fieldPayloadSchema, err)
	}
	if err := domain.CheckPayloadSchema(result); err != nil {
		return fieldRefused(fieldResultSchema, err)
	}
	return nil
}

// checkScheduleInterval refuses a schedule that fires more often than any
// project may.
func checkScheduleInterval(expr string) error {
	return domain.CheckScheduleInterval(expr, domain.DefaultMinScheduleIntervalSecs*time.Second)
}

// checkProjectScheduleInterval refuses a schedule that fires more often than
// the project's min_schedule_interval_secs.
func (s *Server) checkProjectScheduleInterval(ctx context.Context, projectID, expr string) error {
	if expr == "" {
		return nil
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	quota, err := s.projectStore().GetProjectQuota(ctx, scope)
	if err != nil {
		return internalError("failed to load project settings", err)
	}
	if quota == nil || quota.MinScheduleIntervalSecs <= domain.DefaultMinScheduleIntervalSecs {
		return nil
	}
	if err := domain.CheckScheduleInterval(expr, time.Duration(quota.MinScheduleIntervalSecs)*time.Second); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	return nil
}

// queueNameRe is the allowed pattern for queue names: alphanumerics, dashes,
// underscores, 1-63 chars.
var queueNameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,63}$`)

// validateQueueName returns an error if the queue name is non-empty and does not match
// the required pattern ^[A-Za-z0-9_-]{1,63}$.
func validateQueueName(name string) error {
	if name == "" {
		return nil
	}
	if !queueNameRe.MatchString(name) {
		return errors.New("queue_name must match ^[A-Za-z0-9_-]{1,63}$")
	}
	return nil
}

func normalizeJobQueueName(name string) string {
	if name == "" {
		return domain.NewJobDefaults().Queue
	}
	return name
}

const (
	maxTags           = 20
	maxTagKeyLength   = 64
	maxTagValueLength = 256
)

func validateTags(tags map[string]string) error {
	if len(tags) > maxTags {
		return errors.New("too many tags (max 20)")
	}
	for key, value := range tags {
		if key == "" {
			return errors.New("tag keys must be non-empty")
		}
		if len(key) > maxTagKeyLength {
			return errors.New("tag key too long (max 64 characters)")
		}
		if len(value) > maxTagValueLength {
			return errors.New("tag value too long (max 256 characters)")
		}
	}
	return nil
}

// validateRetryConfig validates retry_strategy and retry_delays_secs values.
func validateJobRetryPolicy(policy *domain.RetryPolicy) error {
	if policy == nil {
		return nil
	}
	if err := policy.Validate(); err != nil {
		return fmt.Errorf("invalid retry_policy: %w", err)
	}
	return nil
}

func validateRetryConfig(strategy string, delays []int) error {
	if strategy != "" {
		switch strategy {
		case "exponential", "linear", "fixed", "custom":
			// valid
		default:
			return errors.New("invalid retry_strategy: must be exponential, linear, fixed, or custom")
		}
	}
	for _, d := range delays {
		if d <= 0 {
			return errors.New("retry_delays_secs values must be positive")
		}
	}
	return nil
}

func (s *Server) validateWindowsAgainstRetention(rateLimitWindowSecs, dedupWindowSecs int) error {
	if s.config == nil {
		return nil
	}
	maxSecs := int(s.config.RunRetentionShort.Seconds())
	if maxSecs <= 0 {
		return nil
	}
	if rateLimitWindowSecs > maxSecs {
		return fmt.Errorf("rate_limit_window_secs (%d) exceeds hot retention (%d seconds)", rateLimitWindowSecs, maxSecs)
	}
	if dedupWindowSecs > maxSecs {
		return fmt.Errorf("dedup_window_secs (%d) exceeds hot retention (%d seconds)", dedupWindowSecs, maxSecs)
	}
	return nil
}

// checkTriggerWindowsExclusive refuses a job that would both debounce and batch
// its triggers.
func checkTriggerWindowsExclusive(debounceSecs, batchSecs int) error {
	if debounceSecs > 0 && batchSecs > 0 {
		return errors.New("debounce_window_secs and batch_window_secs are mutually exclusive")
	}
	return nil
}
