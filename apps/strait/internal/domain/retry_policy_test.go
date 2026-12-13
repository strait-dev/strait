package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetryPolicyDelay(t *testing.T) {
	t.Parallel()
	// 0.5 is the middle of the jitter range, so it leaves the delay as computed.
	const noJitter = 0.5
	custom := []int{5, 30, 7200}

	tests := []struct {
		name    string
		policy  RetryPolicy
		attempt int
		want    time.Duration
	}{
		{name: "RUNS-104 linear grows by the initial delay", policy: RetryPolicy{Backoff: RetryBackoffLinear, InitialDelaySecs: 10}, attempt: 3, want: 30 * time.Second},
		{name: "RUNS-104 linear stops at the cap", policy: RetryPolicy{Backoff: RetryBackoffLinear, InitialDelaySecs: 10, MaxDelaySecs: 15}, attempt: 1000, want: 15 * time.Second},
		{name: "RUNS-104 custom reads the entry of the attempt", policy: RetryPolicy{Backoff: RetryBackoffCustom, DelaysSecs: custom}, attempt: 2, want: 30 * time.Second},
		{name: "RUNS-104 custom reuses the last entry", policy: RetryPolicy{Backoff: RetryBackoffCustom, DelaysSecs: custom}, attempt: 9, want: 2 * time.Hour},
		{name: "RUNS-109 a custom delay above an hour is kept", policy: RetryPolicy{Backoff: RetryBackoffCustom, DelaysSecs: []int{86400}}, attempt: 1, want: 24 * time.Hour},
		{name: "RUNS-109 a fixed delay above an hour needs a higher cap", policy: RetryPolicy{Backoff: RetryBackoffFixed, InitialDelaySecs: 7200, MaxDelaySecs: 7200}, attempt: 1, want: 2 * time.Hour},
		{name: "fixed stays", policy: RetryPolicy{Backoff: RetryBackoffFixed, InitialDelaySecs: 10}, attempt: 4, want: 10 * time.Second},
		{name: "exponential doubles", policy: RetryPolicy{}, attempt: 4, want: 8 * time.Second},
		{name: "exponential stops at an hour", policy: RetryPolicy{}, attempt: 60, want: time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.policy.Delay(tt.attempt, noJitter))
		})
	}
}

func TestRetryPolicyJitter(t *testing.T) {
	t.Parallel()
	base := RetryPolicy{Backoff: RetryBackoffFixed, InitialDelaySecs: 100}

	assert.Equal(t, 80*time.Second, base.Delay(1, 0), "the default spreads by 20 percent")

	none := base
	none.JitterPct = new(0)
	assert.Equal(t, 100*time.Second, none.Delay(1, 0))

	half := base
	half.JitterPct = new(50)
	assert.Equal(t, 50*time.Second, half.Delay(1, 0))
}

func TestRetryPolicyAllows(t *testing.T) {
	t.Parallel()

	t.Run("DOM-Q4 non_retryable and code_changed are never retried", func(t *testing.T) {
		t.Parallel()
		assert.False(t, RetryPolicy{}.Allows(FailureReasonNonRetryable))
		assert.False(t, RetryPolicy{}.Allows(FailureReasonCodeChanged))
		assert.True(t, RetryPolicy{}.Allows(FailureReasonJobError))
	})

	t.Run("retry_on narrows what is retried", func(t *testing.T) {
		t.Parallel()
		onlyUnreachable := RetryPolicy{RetryOn: []FailureReason{FailureReasonUnreachable}}
		assert.True(t, onlyUnreachable.Allows(FailureReasonUnreachable))
		assert.False(t, onlyUnreachable.Allows(FailureReasonJobError))
	})
}

func TestRetryPolicyValidate(t *testing.T) {
	t.Parallel()
	require.NoError(t, RetryPolicy{Backoff: RetryBackoffCustom, DelaysSecs: []int{1, MaxRetryDelaySecs}}.Validate())

	invalid := map[string]RetryPolicy{
		"unknown backoff":      {Backoff: "random"},
		"delay above the max":  {DelaysSecs: []int{MaxRetryDelaySecs + 1}},
		"zero delay entry":     {DelaysSecs: []int{0}},
		"jitter above 100":     {JitterPct: new(101)},
		"retry_on never retry": {RetryOn: []FailureReason{FailureReasonNonRetryable}},
		"negative max delay":   {MaxDelaySecs: -1},
	}
	for name, policy := range invalid {
		assert.Error(t, policy.Validate(), name)
	}
}

func TestJobRetryRules(t *testing.T) {
	t.Parallel()
	job := &Job{RetryStrategy: "custom", RetryDelaysSecs: []int{5}}
	assert.Equal(t, RetryPolicy{Backoff: RetryBackoffCustom, DelaysSecs: []int{5}}, job.RetryRules())

	job.RetryPolicy = &RetryPolicy{Backoff: RetryBackoffFixed, InitialDelaySecs: 9}
	rules := job.RetryRules()
	assert.Equal(t, RetryBackoffFixed, rules.Backoff, "retry_policy wins over retry_strategy")
	assert.Equal(t, 9, rules.InitialDelaySecs)
}

func FuzzRetryPolicyDelay(f *testing.F) {
	f.Add(1, 1, 0, "")
	f.Add(-10, 0, 0, "linear")
	f.Add(64, 1<<40, -1, "fixed")

	f.Fuzz(func(t *testing.T, attempt, initial, ceiling int, backoff string) {
		policy := RetryPolicy{Backoff: RetryBackoffPolicy(backoff), InitialDelaySecs: initial, MaxDelaySecs: ceiling}
		if policy.Validate() != nil {
			t.Skip()
		}
		delay := policy.Delay(attempt, 0.5)
		assert.GreaterOrEqual(t, delay, time.Second)
		assert.LessOrEqual(t, delay, MaxRetryDelaySecs*time.Second)
	})
}
