package domain

import (
	"encoding/json"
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
	require.NoError(t, RetryPolicy{
		GiveUpAfterSecs: 3600, WindowCron: "* 9-16 * * 1-5", WindowTimezone: "America/Sao_Paulo",
	}.Validate())

	invalid := map[string]RetryPolicy{
		"unknown backoff":      {Backoff: "random"},
		"delay above the max":  {DelaysSecs: []int{MaxRetryDelaySecs + 1}},
		"zero delay entry":     {DelaysSecs: []int{0}},
		"jitter above 100":     {JitterPct: new(101)},
		"retry_on never retry": {RetryOn: []FailureReason{FailureReasonNonRetryable}},
		"negative max delay":   {MaxDelaySecs: -1},
		"negative give up":     {GiveUpAfterSecs: -1},
		"give up too late":     {GiveUpAfterSecs: MaxRetryDelaySecs + 1},
		"unreadable window":    {WindowCron: "business hours"},
		"window never opens":   {WindowCron: "* * 30 2 *"},
		"window with a zone":   {WindowCron: "TZ=UTC * 9-16 * * *"},
		"unknown zone":         {WindowCron: "* 9-16 * * *", WindowTimezone: "Mars/Olympus"},
		"zone of the host":     {WindowCron: "* 9-16 * * *", WindowTimezone: "Local"},
		"zone without window":  {WindowTimezone: "Europe/Lisbon"},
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

func TestRetryPolicyForStep(t *testing.T) {
	t.Parallel()
	job := RetryPolicy{Backoff: RetryBackoffCustom, DelaysSecs: []int{7, 70}, MaxDelaySecs: 600, JitterPct: new(50)}
	for _, tc := range []struct {
		name   string
		step   PipelineStep
		delays []time.Duration
	}{
		{"a step that sets nothing keeps the job's delays", PipelineStep{RetryMaxAttempts: 5}, []time.Duration{7 * time.Second, 70 * time.Second}},
		{"a backoff replaces the job's list", PipelineStep{RetryBackoff: RetryBackoffFixed}, []time.Duration{time.Second, time.Second}},
		{"an initial delay alone doubles", PipelineStep{RetryInitialDelaySecs: 10}, []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second}},
		{"a cap bounds it", PipelineStep{RetryInitialDelaySecs: 10, RetryMaxDelaySecs: 25}, []time.Duration{10 * time.Second, 20 * time.Second, 25 * time.Second}},
		{"linear", PipelineStep{RetryBackoff: RetryBackoffLinear, RetryInitialDelaySecs: 4}, []time.Duration{4 * time.Second, 8 * time.Second, 12 * time.Second}},
	} {
		t.Run("PIPE-099 "+tc.name, func(t *testing.T) {
			t.Parallel()
			policy := job.ForStep(&tc.step)
			for i, want := range tc.delays {
				assert.Equal(t, want, policy.Delay(i+1, 0.5), "attempt %d", i+1)
				assert.Equal(t, want/2, policy.Delay(i+1, 0), "the jitter stays the job's, attempt %d", i+1)
			}
		})
	}
	assert.Equal(t, []int{7, 70}, job.DelaysSecs, "the job's policy is not changed")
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

// The delays a policy gave before it could hold a window or a time limit. A stored policy keeps
// its meaning: the same attempt and the same random number give the same delay.
func TestRetryPolicyKeepsTheDelaysOfStoredPolicies_RUNS105(t *testing.T) {
	t.Parallel()
	attempts := []int{1, 2, 3, 5, 40}
	randoms := []float64{0, 0.75}

	tests := []struct {
		stored string
		// wantMs holds the delay of each attempt for each random number.
		wantMs []int64
	}{
		{`{}`, []int64{800, 1100, 1600, 2200, 3200, 4400, 12800, 17600, 2880000, 3960000}},
		{
			`{"backoff":"exponential","initial_delay_secs":3,"max_delay_secs":20}`,
			[]int64{2400, 3300, 4800, 6600, 9600, 13200, 16000, 22000, 16000, 22000},
		},
		{
			`{"backoff":"exponential","initial_delay_secs":30,"jitter_pct":0}`,
			[]int64{30000, 30000, 60000, 60000, 120000, 120000, 480000, 480000, 3600000, 3600000},
		},
		{
			`{"backoff":"linear","initial_delay_secs":10,"max_delay_secs":45}`,
			[]int64{8000, 11000, 16000, 22000, 24000, 33000, 36000, 49500, 36000, 49500},
		},
		{
			`{"backoff":"fixed","initial_delay_secs":60,"jitter_pct":100}`,
			[]int64{0, 90000, 0, 90000, 0, 90000, 0, 90000, 0, 90000},
		},
		{
			`{"backoff":"custom","delays_secs":[1,5,30]}`,
			[]int64{800, 1100, 4000, 5500, 24000, 33000, 24000, 33000, 24000, 33000},
		},
		{
			`{"backoff":"custom","delays_secs":[1,5,30],"max_delay_secs":10}`,
			[]int64{800, 1100, 4000, 5500, 8000, 11000, 8000, 11000, 8000, 11000},
		},
		{
			`{"backoff":"custom","initial_delay_secs":2}`,
			[]int64{1600, 2200, 3200, 4400, 6400, 8800, 25600, 35200, 2880000, 3960000},
		},
	}
	for _, tt := range tests {
		t.Run(tt.stored, func(t *testing.T) {
			t.Parallel()
			var policy RetryPolicy
			require.NoError(t, json.Unmarshal([]byte(tt.stored), &policy))
			require.NoError(t, policy.Validate())

			got := make([]int64, 0, len(attempts)*len(randoms))
			for _, attempt := range attempts {
				for _, random := range randoms {
					next := policy.Next(FailedAttempt{
						Attempt: attempt, MaxAttempts: 100, Reason: FailureReasonJobError, Random: random,
						Now: time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC),
					})
					require.True(t, next.Retry())
					got = append(got, next.Wait.Milliseconds())
				}
			}
			assert.Equal(t, tt.wantMs, got)
		})
	}
}

func TestRetryPolicyNext(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.March, 2, 12, 0, 0, 0, time.UTC)
	exact := RetryPolicy{Backoff: RetryBackoffFixed, InitialDelaySecs: 10, JitterPct: new(0)}
	with := func(change func(*RetryPolicy)) RetryPolicy {
		policy := exact
		change(&policy)
		return policy
	}
	giveUpAfterAMinute := with(func(p *RetryPolicy) { p.GiveUpAfterSecs = 60 })
	onlyUnreachable := with(func(p *RetryPolicy) { p.RetryOn = []FailureReason{FailureReasonUnreachable} })

	tests := []struct {
		name   string
		policy RetryPolicy
		failed FailedAttempt
		want   RetryDecision
	}{
		{
			name: "RUNS-105 an attempt with budget left is retried after its delay", policy: exact,
			failed: FailedAttempt{Attempt: 2, MaxAttempts: 3, Reason: FailureReasonJobError},
			want:   RetryDecision{Wait: 10 * time.Second},
		},
		{
			name: "RUNS-105 the last attempt gives up by count", policy: exact,
			failed: FailedAttempt{Attempt: 3, MaxAttempts: 3, Reason: FailureReasonJobError},
			want:   RetryDecision{Stop: RetryStopAttempts},
		},
		{
			name: "a reason no policy retries stops at once", policy: exact,
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 3, Reason: FailureReasonNonRetryable},
			want:   RetryDecision{Stop: RetryStopReason},
		},
		{
			name: "RUNS-118 code_changed stops at once", policy: exact,
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 3, Reason: FailureReasonCodeChanged},
			want:   RetryDecision{Stop: RetryStopReason},
		},
		{
			name: "a reason outside retry_on stops at once", policy: onlyUnreachable,
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 3, Reason: FailureReasonJobError},
			want:   RetryDecision{Stop: RetryStopReason},
		},
		{
			name: "an attempt that ran out of time is retried whatever retry_on holds", policy: onlyUnreachable,
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 3},
			want:   RetryDecision{Wait: 10 * time.Second},
		},
		{
			name: "the delay the target asked for is a floor", policy: exact,
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 3, Reason: FailureReasonJobError, RetryAfter: time.Minute},
			want:   RetryDecision{Wait: time.Minute},
		},
		{
			name: "the delay the target asked for is held to an hour", policy: exact,
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 3, Reason: FailureReasonJobError, RetryAfter: 24 * time.Hour},
			want:   RetryDecision{Wait: time.Hour},
		},
		{
			name: "RUNS-107 a retry that starts exactly at the limit is made", policy: giveUpAfterAMinute,
			failed: FailedAttempt{Attempt: 4, MaxAttempts: 100, Reason: FailureReasonJobError, FirstStartedAt: now.Add(-50 * time.Second)},
			want:   RetryDecision{Wait: 10 * time.Second},
		},
		{
			name: "RUNS-107 a retry that would start after the limit is not made, with attempts left", policy: giveUpAfterAMinute,
			failed: FailedAttempt{Attempt: 4, MaxAttempts: 100, Reason: FailureReasonJobError, FirstStartedAt: now.Add(-51 * time.Second)},
			want:   RetryDecision{Stop: RetryStopTime},
		},
		{
			name: "RUNS-107 the delay the target asked for counts against the limit", policy: giveUpAfterAMinute,
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 100, Reason: FailureReasonJobError, RetryAfter: 61 * time.Second},
			want:   RetryDecision{Stop: RetryStopTime},
		},
		{
			name: "RUNS-107 the wait for a window counts against the limit",
			policy: with(func(p *RetryPolicy) {
				p.GiveUpAfterSecs = 3600
				p.WindowCron = "* 9 * * *"
			}),
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 100, Reason: FailureReasonJobError, FirstStartedAt: now},
			want:   RetryDecision{Stop: RetryStopTime},
		},
		{
			name: "RUNS-106 a stored window this host cannot read does not cost the retry",
			policy: with(func(p *RetryPolicy) {
				p.WindowCron = "* 9 * * *"
				p.WindowTimezone = "Mars/Olympus"
			}),
			failed: FailedAttempt{Attempt: 1, MaxAttempts: 3, Reason: FailureReasonJobError},
			want:   RetryDecision{Wait: 10 * time.Second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			failed := tt.failed
			failed.Now, failed.Random = now, 0.9
			assert.Equal(t, tt.want, tt.policy.Next(failed))
		})
	}
}

// Business hours in New York, whose clocks go forward on 8 March 2026 and back on 1 November.
func TestRetryPolicyWindowAcrossDaylightSaving_RUNS106(t *testing.T) {
	t.Parallel()
	policy := RetryPolicy{
		Backoff: RetryBackoffFixed, InitialDelaySecs: 60, JitterPct: new(0),
		WindowCron: "* 9-16 * * 1-5", WindowTimezone: "America/New_York",
	}
	everyNight := policy
	everyNight.WindowCron = "30-59 2 * * *"

	tests := []struct {
		name   string
		policy RetryPolicy
		now    string
		want   string
	}{
		{"inside the window the delay stands", policy, "2026-03-06T15:00:00Z", "2026-03-06T15:01:00Z"},
		{"a Friday evening waits for Monday, an hour earlier in UTC after the change", policy, "2026-03-06T22:30:00Z", "2026-03-09T13:00:00Z"},
		{"before the change nine o'clock is fourteen in UTC", policy, "2026-03-05T22:30:00Z", "2026-03-06T14:00:00Z"},
		{"a Friday evening in autumn waits for Monday, an hour later in UTC", policy, "2026-10-30T21:30:00Z", "2026-11-02T14:00:00Z"},
		{"a window inside the skipped hour opens the next night", everyNight, "2026-03-08T06:00:00Z", "2026-03-09T06:30:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			now, err := time.Parse(time.RFC3339, tt.now)
			require.NoError(t, err)
			next := tt.policy.Next(FailedAttempt{Attempt: 1, MaxAttempts: 2, Reason: FailureReasonJobError, Now: now})
			require.True(t, next.Retry())
			assert.Equal(t, tt.want, now.Add(next.Wait).UTC().Format(time.RFC3339))
		})
	}
}
