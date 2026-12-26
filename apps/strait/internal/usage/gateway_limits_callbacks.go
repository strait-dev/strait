package usage

import (
	"context"
	"time"

	"strait/internal/domain"
)

// CallbackBucket is a token bucket every process shares. TakeToken takes one token from the
// bucket of key and returns how many are left, or how long until there is one.
type CallbackBucket interface {
	TakeToken(ctx context.Context, key string, perSecond, burst int64) (remaining int64, wait time.Duration)
}

// CallbackLimiter holds the rate limit of serve() callbacks. Each project has a bucket of its
// own, apart from its REST requests and its worker messages.
type CallbackLimiter struct {
	limits *GatewayLimits
	bucket CallbackBucket
}

// CallbackQuota is what is left of a project's callback limit.
type CallbackQuota struct {
	// Limited is false when the project has no limit; the other fields are then zero.
	Limited   bool
	PerSecond int64
	Remaining int64
}

// NewCallbackLimiter returns the limiter of serve() callbacks.
func NewCallbackLimiter(limits *GatewayLimits, bucket CallbackBucket) *CallbackLimiter {
	return &CallbackLimiter{limits: limits, bucket: bucket}
}

// Admit counts one callback of the project. One past the limit returns *OverLimitError, whose
// ResetAt is when the next callback is admitted.
func (c *CallbackLimiter) Admit(ctx context.Context, projectID string) (CallbackQuota, error) {
	project := c.limits.use(ctx, projectID, 0)
	perSecond := c.limits.resolve(projectID, LimitServeCallbacksPerSecond, project.settings.Load().ServeCallbacksPerSecond).rate()
	if perSecond == 0 {
		return CallbackQuota{}, nil
	}
	remaining, wait := c.bucket.TakeToken(ctx, "usage:callbacks:"+projectID, perSecond, perSecond*domain.MessageBurstSeconds)
	quota := CallbackQuota{Limited: true, PerSecond: perSecond, Remaining: remaining}
	if wait > 0 {
		return quota, &OverLimitError{
			ProjectID: projectID, Kind: string(LimitServeCallbacksPerSecond),
			Limit: perSecond, Used: perSecond, ResetAt: c.limits.svc.now().Add(wait),
		}
	}
	return quota, nil
}
