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
	defaultRetryAfterCap    = time.Hour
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
	// GiveUpAfterSecs ends the retries when the next attempt would start more than this long
	// after the first failed attempt started, whatever is left of the attempt budget. Zero
	// means no limit.
	GiveUpAfterSecs int `json:"give_up_after_secs,omitempty"`
	// WindowCron names the minutes in which a retry may start, as a five field cron expression.
	// A retry due outside them waits until the window opens. Empty means any time.
	WindowCron string `json:"window_cron,omitempty"`
	// WindowTimezone is the time zone WindowCron is read in. Empty means UTC.
	WindowTimezone string `json:"window_timezone,omitempty"`
}

// RetryStop says why a failed attempt is the last one.
type RetryStop string

const (
	// RetryStopNone is the stop of an attempt that is retried.
	RetryStopNone RetryStop = ""
	// RetryStopAttempts means that the attempt budget is spent.
	RetryStopAttempts RetryStop = "attempts"
	// RetryStopReason means that the policy does not retry the failure reason.
	RetryStopReason RetryStop = "reason"
	// RetryStopTime means that the next attempt would start after GiveUpAfterSecs.
	RetryStopTime RetryStop = "time"
)

// FailedAttempt is what the decision about the next attempt is made from. The policy reads no
// clock and draws no random number: both are here.
type FailedAttempt struct {
	Attempt     int
	MaxAttempts int
	// Reason is why the attempt failed. FailureReasonNone stands for an attempt that ran out of
	// time, which every policy retries.
	Reason FailureReason
	// Now is the clock of the database, and FirstStartedAt a time that clock stamped: the start
	// of the first attempt that failed. The zero time means this attempt started now.
	Now, FirstStartedAt time.Time
	// RetryAfter is the delay the target asked for, or zero. It is a floor under the delay of
	// the policy, whose cap bounds it, so a target cannot park the work.
	RetryAfter time.Duration
	// Random is a number in [0, 1) that picks the jitter.
	Random float64
}

// RetryDecision is the answer of RetryPolicy.Next.
type RetryDecision struct {
	// Wait is how long after Now the next attempt is due. It means nothing next to a Stop.
	Wait time.Duration
	Stop RetryStop
}

// Retry reports whether there is a next attempt.
func (d RetryDecision) Retry() bool { return d.Stop == RetryStopNone }

// Next decides whether a failed attempt is followed by another, and when.
func (p RetryPolicy) Next(failed FailedAttempt) RetryDecision {
	if failed.Attempt >= failed.MaxAttempts {
		return RetryDecision{Stop: RetryStopAttempts}
	}
	if failed.Reason != FailureReasonNone && !p.Allows(failed.Reason) {
		return RetryDecision{Stop: RetryStopReason}
	}

	wait := p.Delay(failed.Attempt, failed.Random)
	if failed.RetryAfter > 0 {
		wait = max(wait, min(failed.RetryAfter, p.retryAfterCap()))
	}
	if p.WindowCron != "" {
		// A window that cannot be read, such as one in a zone this host does not know, must not
		// cost the attempt: the retry then runs without it.
		if opens, err := ExecutionWindowOpensAt(p.WindowCron, p.WindowTimezone, failed.Now.Add(wait)); err == nil {
			wait = opens.Sub(failed.Now)
		}
	}
	if p.GiveUpAfterSecs > 0 {
		first := failed.FirstStartedAt
		if first.IsZero() {
			first = failed.Now
		}
		if failed.Now.Add(wait).Sub(first) > time.Duration(p.GiveUpAfterSecs)*time.Second {
			return RetryDecision{Stop: RetryStopTime}
		}
	}
	return RetryDecision{Wait: wait}
}

// TimeUpError is the error of work that stopped by RetryStopTime, whose last attempt failed with
// errMsg.
func (p RetryPolicy) TimeUpError(errMsg string) string {
	return fmt.Sprintf("gave up, the next attempt would start more than %d seconds after the first: %s", p.GiveUpAfterSecs, errMsg)
}

// ReadsClock reports whether the decision depends on the time of day or on the time since the
// first attempt, and not on the attempt alone.
func (p RetryPolicy) ReadsClock() bool { return p.GiveUpAfterSecs > 0 || p.WindowCron != "" }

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
	if p.GiveUpAfterSecs < 0 || p.GiveUpAfterSecs > MaxRetryDelaySecs {
		return fmt.Errorf("give_up_after_secs must be between 0 and %d", MaxRetryDelaySecs)
	}
	return p.validateWindow()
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

// ForStep is the policy of a pipeline step that runs a job with policy p: what the step sets replaces
// the job's. A step that sets any delay setting replaces the shape of the delays too.
func (p RetryPolicy) ForStep(step *PipelineStep) RetryPolicy {
	if step.RetryBackoff != "" || step.RetryInitialDelaySecs > 0 || step.RetryMaxDelaySecs > 0 {
		p.Backoff = cmp.Or(step.RetryBackoff, RetryBackoffExponential)
		p.DelaysSecs = nil
	}
	p.InitialDelaySecs = cmp.Or(step.RetryInitialDelaySecs, p.InitialDelaySecs)
	p.MaxDelaySecs = cmp.Or(step.RetryMaxDelaySecs, p.MaxDelaySecs)
	return p
}

func (p RetryPolicy) retryAfterCap() time.Duration {
	if p.MaxDelaySecs > 0 {
		return time.Duration(p.MaxDelaySecs) * time.Second
	}
	return defaultRetryAfterCap
}

func (p RetryPolicy) validateWindow() error {
	if p.WindowCron == "" {
		if p.WindowTimezone != "" {
			return errors.New("window_timezone needs a window_cron")
		}
		return nil
	}
	if p.WindowTimezone == serverTimezone {
		return errors.New("window_timezone is not a known time zone")
	}
	if _, err := time.LoadLocation(p.WindowTimezone); err != nil {
		return errors.New("window_timezone is not a known time zone")
	}
	if namesZone(p.WindowCron) {
		return errors.New("window_cron must not name a time zone, use window_timezone")
	}
	// Any start finds a window that opens at all: the search covers years.
	if _, err := ExecutionWindowOpensAt(p.WindowCron, p.WindowTimezone, scheduleScanStart); err != nil {
		return errors.New("window_cron must be a five field cron expression that matches some minute")
	}
	return nil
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
