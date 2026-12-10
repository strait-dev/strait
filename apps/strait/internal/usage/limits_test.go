package usage

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseLimits(t *testing.T) {
	t.Parallel()

	t.Run("USE-123 limits load for project A only and project B follows the default rule", func(t *testing.T) {
		t.Parallel()
		limits, err := ParseLimits(`{"projects":{"A":{"runs_per_month":100,"jobs":3}}}`)
		require.NoError(t, err)

		v, ok := limits.Lookup("A", MeterLimitKey(MeterRuns, PeriodMonth))
		assert.True(t, ok)
		assert.EqualValues(t, 100, v)
		_, ok = limits.Lookup("B", MeterLimitKey(MeterRuns, PeriodMonth))
		assert.False(t, ok, "no entry and no instance default means no limit")
		assert.Equal(t, []string{"A"}, limits.Projects())
	})

	t.Run("USE-123 a project value overrides the instance default and unlisted keys inherit it", func(t *testing.T) {
		t.Parallel()
		limits, err := ParseLimits(`{"default":{"jobs":10,"members":5},"projects":{"A":{"jobs":20}}}`)
		require.NoError(t, err)
		v, _ := limits.Lookup("A", LimitJobs)
		assert.EqualValues(t, 20, v)
		v, ok := limits.Lookup("A", LimitMembers)
		assert.True(t, ok)
		assert.EqualValues(t, 5, v, "an unlisted key falls back to the default")
		v, _ = limits.Lookup("B", LimitJobs)
		assert.EqualValues(t, 10, v)
	})

	t.Run("USE-126 no config means no limit and the instance default is the only fallback", func(t *testing.T) {
		t.Parallel()
		for _, raw := range []string{"", "  ", "{}"} {
			limits, err := ParseLimits(raw)
			require.NoError(t, err, raw)
			_, ok := limits.Lookup("any", LimitJobs)
			assert.False(t, ok, raw)
		}
		var nilLimits *Limits
		_, ok := nilLimits.Lookup("any", LimitJobs)
		assert.False(t, ok)
	})

	t.Run("USE-126 unlimited for one project overrides the default", func(t *testing.T) {
		t.Parallel()
		limits, err := ParseLimits(`{"default":{"jobs":10},"projects":{"vip":{"jobs":"unlimited"}}}`)
		require.NoError(t, err)
		_, ok := limits.Lookup("vip", LimitJobs)
		assert.False(t, ok)
		v, ok := limits.Lookup("other", LimitJobs)
		assert.True(t, ok)
		assert.EqualValues(t, 10, v)
	})

	t.Run("USE-127 invalid values fail with an error naming the key", func(t *testing.T) {
		t.Parallel()
		cases := []struct{ name, raw, key string }{
			{"negative", `{"default":{"jobs":-1}}`, "default.jobs"},
			{"zero", `{"default":{"jobs":0}}`, "default.jobs"},
			{"string", `{"projects":{"A":{"jobs":"many"}}}`, "projects.A.jobs"},
			{"fractional", `{"default":{"runs_per_day":1.5}}`, "default.runs_per_day"},
			{"null", `{"default":{"jobs":null}}`, "default.jobs"},
			{"unknown meter", `{"default":{"bandwidth_per_day":10}}`, "default.bandwidth_per_day"},
			{"unknown key", `{"projects":{"A":{"widgets":3}}}`, "projects.A.widgets"},
			{"unknown top level", `{"defaults":{}}`, "defaults"},
			{"empty project id", `{"projects":{"":{"jobs":1}}}`, "projects"},
			{"not an object", `[1,2]`, "USAGE_LIMITS"},
			{"overflow", `{"default":{"jobs":99999999999999999999}}`, "default.jobs"},
			{"trailing data", `{} {}`, "USAGE_LIMITS"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				limits, err := ParseLimits(tc.raw)
				require.Error(t, err)
				assert.Nil(t, limits, "nothing is applied")
				var cfgErr *ConfigError
				require.ErrorAs(t, err, &cfgErr)
				assert.Equal(t, tc.key, cfgErr.Field)
			})
		}
	})

	t.Run("USE-127 a good project next to a bad one still applies nothing", func(t *testing.T) {
		t.Parallel()
		limits, err := ParseLimits(`{"projects":{"good":{"jobs":1},"bad":{"jobs":-5}}}`)
		require.Error(t, err)
		assert.Nil(t, limits)
	})

	t.Run("CFG-033 every documented key parses", func(t *testing.T) {
		t.Parallel()
		raw := `{"default":{"concurrency":10,"run_retention_days":30,"record_retention_days":90,` +
			`"rest_requests_per_minute":600,"jobs":1,"environments":1,"members":1,"log_drains":1,` +
			`"channels":1,"cron_schedules":1,"workers":1,"projects":1,"event_triggers":1,` +
			`"max_dispatch_priority":5,"pipeline_steps":20,"subscriptions_per_source":50}}`
		limits, err := ParseLimits(raw)
		require.NoError(t, err)
		for _, key := range []LimitKey{
			LimitConcurrency, LimitRunRetentionDays, LimitRecordRetentionDays, LimitRESTRequestsPerMinute,
			LimitMaxDispatchPriority, LimitPipelineSteps,
		} {
			_, ok := limits.Lookup("p", key)
			assert.True(t, ok, key)
		}
		for _, key := range ResourceKeys() {
			_, ok := limits.Lookup("p", key)
			assert.True(t, ok, key)
		}
		for _, m := range Meters() {
			for _, p := range []Period{PeriodDay, PeriodMonth} {
				_, err := ParseLimits(`{"default":{"` + string(MeterLimitKey(m, p)) + `":5}}`)
				assert.NoError(t, err, "%s per %s", m, p)
			}
		}
	})

	t.Run("USE-123 a huge value is accepted as written", func(t *testing.T) {
		t.Parallel()
		limits, err := ParseLimits(`{"default":{"token_cost_per_month":9223372036854775807}}`)
		require.NoError(t, err)
		v, _ := limits.Lookup("p", MeterLimitKey(MeterTokenCost, PeriodMonth))
		assert.Equal(t, int64(9223372036854775807), v)
	})
}

func TestSubscriptionsPerSourceDefault(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		project string
		want    int64
		limited bool
	}{
		{name: "TRIG-084 nothing configured limits a source to 100", raw: "", project: "p", want: 100, limited: true},
		{name: "TRIG-084 the instance default replaces it", raw: `{"default":{"subscriptions_per_source":7}}`, project: "p", want: 7, limited: true},
		{
			name: "TRIG-084 a project value replaces both", project: "A", want: 3, limited: true,
			raw: `{"default":{"subscriptions_per_source":7},"projects":{"A":{"subscriptions_per_source":3}}}`,
		},
		{name: "TRIG-084 unlimited lifts it for the instance", raw: `{"default":{"subscriptions_per_source":"unlimited"}}`, project: "p"},
		{name: "TRIG-084 unlimited lifts it for one project", raw: `{"projects":{"A":{"subscriptions_per_source":"unlimited"}}}`, project: "A"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			limits, err := ParseLimits(tc.raw)
			require.NoError(t, err)

			got, limited := limits.Lookup(tc.project, LimitSubscriptionsPerSource)

			assert.Equal(t, tc.limited, limited)
			if tc.limited {
				assert.Equal(t, tc.want, got)
			}
		})
	}
}

func TestServiceLimits(t *testing.T) {
	t.Parallel()

	t.Run("USE-045 retention days come from config and an unset project keeps its own default", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"projects":{"p1":{"run_retention_days":14,"record_retention_days":365}}}`, ModeEnforce)
		days, ok := h.svc.RetentionDays("p1", RetentionRuns)
		assert.True(t, ok)
		assert.Equal(t, 14, days)
		days, ok = h.svc.RetentionDays("p1", RetentionRecord)
		assert.True(t, ok)
		assert.Equal(t, 365, days)
		_, ok = h.svc.RetentionDays("p2", RetentionRuns)
		assert.False(t, ok, "no value means the caller keeps its default, never a shorter one")
	})

	t.Run("USE-045 a store outage cannot change retention because it is read from config", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"run_retention_days":30}}`, ModeEnforce)
		h.store.FailWith(errors.New("db down"))
		days, ok := h.svc.RetentionDays("p1", RetentionRuns)
		assert.True(t, ok)
		assert.Equal(t, 30, days)
	})

	t.Run("USE-047 the concurrency cap comes from config and is absent when unset", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"projects":{"p1":{"concurrency":8}}}`, ModeEnforce)
		cap1, ok := h.svc.Concurrency("p1")
		assert.True(t, ok)
		assert.Equal(t, 8, cap1)
		_, ok = h.svc.Concurrency("p2")
		assert.False(t, ok)
	})
}
