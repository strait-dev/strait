package domain

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"
)

// The delay shapes only a job's retry policy offers, besides exponential and fixed.
const (
	RetryBackoffLinear RetryBackoffPolicy = "linear"
	RetryBackoffCustom RetryBackoffPolicy = "custom"
)

const (
	// MaxRetryDelaySecs bounds one retry delay.
	MaxRetryDelaySecs = 30 * 24 * 60 * 60

	maxRetryDelayEntries    = 100
	defaultRetryDelayCap    = time.Hour
	defaultRetryJitterPct   = 20
	minimumRetryDelay       = time.Second
	maximumRetryDelayLength = MaxRetryDelaySecs * time.Second
)

// RetryPolicy says how a failed attempt is retried. It is data stored on a job; the attempt
// budget is not part of it, because a run carries its own.
type RetryPolicy struct {
	Backoff RetryBackoffPolicy `json:"backoff,omitempty"`
	// InitialDelaySecs is the delay after the first attempt, and the step of the other shapes.
	InitialDelaySecs int `json:"initial_delay_secs,omitempty"`
	// MaxDelaySecs caps every delay. Zero means one hour, or MaxRetryDelaySecs for custom.
	MaxDelaySecs int `json:"max_delay_secs,omitempty"`
	// DelaysSecs holds the custom delay of each attempt; later attempts reuse the last.
	DelaysSecs []int `json:"delays_secs,omitempty"`
	// JitterPct spreads each delay by that percent either way. Nil means 20.
	JitterPct *int `json:"jitter_pct,omitempty"`
	// RetryOn lists the failure reasons that are retried. Empty means every reason a retry
	// can fix.
	RetryOn []FailureReason `json:"retry_on,omitempty"`
}

// Validate reports the first setting that is out of bounds.
func (p RetryPolicy) Validate() error {
	switch p.Backoff {
	case "", RetryBackoffExponential, RetryBackoffFixed, RetryBackoffLinear, RetryBackoffCustom:
	default:
		return errors.New("backoff must be exponential, fixed, linear, or custom")
	}
	if err := p.validateDelays(); err != nil {
		return err
	}
	if p.JitterPct != nil && (*p.JitterPct < 0 || *p.JitterPct > 100) {
		return errors.New("jitter_pct must be between 0 and 100")
	}
	for _, reason := range p.RetryOn {
		if !reason.Valid() || reason.NeverRetry() {
			return errors.New("retry_on holds job_error, unreachable, crash, or system_error")
		}
	}
	return nil
}

// Allows reports whether an attempt that failed for reason may be retried.
func (p RetryPolicy) Allows(reason FailureReason) bool {
	if reason.NeverRetry() {
		return false
	}
	return len(p.RetryOn) == 0 || slices.Contains(p.RetryOn, reason)
}

// Delay is the wait before the attempt that follows attempt. random is a number in [0, 1) that
// picks the jitter.
func (p RetryPolicy) Delay(attempt int, random float64) time.Duration {
	attempt = max(attempt, 1)
	initial := time.Duration(max(p.InitialDelaySecs, 1)) * time.Second
	ceiling := time.Duration(p.MaxDelaySecs) * time.Second
	custom := p.Backoff == RetryBackoffCustom && len(p.DelaysSecs) > 0
	if ceiling <= 0 {
		ceiling = defaultRetryDelayCap
		if custom {
			ceiling = maximumRetryDelayLength
		}
	}

	var delay time.Duration
	switch {
	case custom:
		delay = time.Duration(p.DelaysSecs[min(attempt, len(p.DelaysSecs))-1]) * time.Second
	case p.Backoff == RetryBackoffFixed:
		delay = initial
	case p.Backoff == RetryBackoffLinear:
		delay = ceiling
		if time.Duration(attempt) <= ceiling/initial {
			delay = initial * time.Duration(attempt)
		}
	default:
		delay = initial
		for range attempt - 1 {
			if delay >= ceiling/2 {
				delay = ceiling
				break
			}
			delay *= 2
		}
	}
	delay = max(min(delay, ceiling), minimumRetryDelay)

	jitter := defaultRetryJitterPct
	if p.JitterPct != nil {
		jitter = *p.JitterPct
	}
	spread := float64(delay) * float64(jitter) / 100
	return delay + time.Duration((random*2-1)*spread)
}

func (p RetryPolicy) validateDelays() error {
	if p.InitialDelaySecs < 0 || p.InitialDelaySecs > MaxRetryDelaySecs {
		return fmt.Errorf("initial_delay_secs must be between 0 and %d", MaxRetryDelaySecs)
	}
	if p.MaxDelaySecs < 0 || p.MaxDelaySecs > MaxRetryDelaySecs {
		return fmt.Errorf("max_delay_secs must be between 0 and %d", MaxRetryDelaySecs)
	}
	if len(p.DelaysSecs) > maxRetryDelayEntries {
		return fmt.Errorf("delays_secs holds at most %d entries", maxRetryDelayEntries)
	}
	for _, delay := range p.DelaysSecs {
		if delay <= 0 || delay > MaxRetryDelaySecs {
			return fmt.Errorf("delays_secs entries must be between 1 and %d", MaxRetryDelaySecs)
		}
	}
	return nil
}

// RetryRules is the retry policy in force for runs of the job: retry_policy, with
// retry_strategy and retry_delays_secs filling what it leaves unset.
func (j *Job) RetryRules() RetryPolicy {
	var rules RetryPolicy
	if j.RetryPolicy != nil {
		rules = *j.RetryPolicy
	}
	rules.Backoff = cmp.Or(rules.Backoff, RetryBackoffPolicy(j.RetryStrategy), RetryBackoffExponential)
	if len(rules.DelaysSecs) == 0 {
		rules.DelaysSecs = j.RetryDelaysSecs
	}
	return rules
}

// CloneRetryPolicy returns a copy that shares nothing with p, or nil.
func CloneRetryPolicy(p *RetryPolicy) *RetryPolicy {
	if p == nil {
		return nil
	}
	cloned := *p
	cloned.DelaysSecs = slices.Clone(p.DelaysSecs)
	cloned.RetryOn = slices.Clone(p.RetryOn)
	if p.JitterPct != nil {
		pct := *p.JitterPct
		cloned.JitterPct = &pct
	}
	return &cloned
}
