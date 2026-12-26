package workflows

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
)

// stepPolicy is a retry policy as data, as a step or a workflow sends it: the retry policy of a job and the number
// of tries.
type stepPolicy struct {
	domain.RetryPolicy

	MaxAttempts int
	// Default says that the customer wrote no policy.
	Default bool
}

// parseRetryPolicy reads a retry policy. Nil or null is the default: three tries, exponential. A field this server
// does not know is refused, so a policy is never taken as something other than what it says.
func parseRetryPolicy(raw json.RawMessage) (stepPolicy, error) {
	policy := stepPolicy{MaxAttempts: domain.DefaultWorkflowAttempts}
	if raw == nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		policy.Default = true
		return policy, nil
	}
	var data struct {
		domain.RetryPolicy

		MaxAttempts *int `json:"max_attempts"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&data); err != nil {
		return stepPolicy{}, fmt.Errorf("is not a retry policy: %w", err)
	}
	if err := data.Validate(); err != nil {
		return stepPolicy{}, err
	}
	policy.RetryPolicy = data.RetryPolicy
	if data.MaxAttempts != nil {
		if *data.MaxAttempts < 1 || *data.MaxAttempts > MaxStepAttempt {
			return stepPolicy{}, fmt.Errorf("max_attempts is 1 to %d", MaxStepAttempt)
		}
		policy.MaxAttempts = *data.MaxAttempts
	}
	return policy, nil
}

// Next decides whether the failed try number attempt of a step is followed by another, and when.
func (p stepPolicy) Next(now time.Time, attempt int, retryAfter time.Duration, random float64) domain.RetryDecision {
	return p.RetryPolicy.Next(domain.FailedAttempt{
		Attempt: attempt, MaxAttempts: p.MaxAttempts, Reason: domain.FailureReasonJobError, Now: now,
		RetryAfter: retryAfter, Random: random,
	})
}
