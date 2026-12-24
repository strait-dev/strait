package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func describeService() *Service {
	return &Service{
		checkURL: func(_ context.Context, rawURL string) error {
			if rawURL == "http://169.254.169.254/" {
				return errors.New("metadata")
			}
			return nil
		},
		checkProtocol: onlyCurrentProtocol,
	}
}

// CLI-041: Strait sends a dsc_ run id on a describe call, in the alphabet and length of every public id.
func TestCLI041_DescribeRunIDIsADscID(t *testing.T) {
	t.Parallel()
	id, err := newDescribeRunID()
	require.NoError(t, err)
	assert.Regexp(t, `^dsc_[0-9a-hjkmnp-tv-z]{26}$`, id)
	other, err := newDescribeRunID()
	require.NoError(t, err)
	assert.NotEqual(t, id, other)
}

// CLI-041: the answer of a describe call is checked as a registration is, and each fault is describe_invalid with the
// field it is about; a per-build URL the SSRF guard refuses is ssrf_blocked.
func TestCLI041_ParseDescription(t *testing.T) {
	t.Parallel()
	const head = `{"protocol":"1.0","sdk":"@strait/ts@0.7.0","code_version":"3f9c2ab",`
	cases := []struct {
		name, body, code, field string
	}{
		{name: "not JSON", body: `<html>`, code: CodeDescribeInvalid},
		{name: "another protocol", body: `{"protocol":"2.0","sdk":"x","code_version":"a","url":null,"workflows":[{"slug":"a"}],"jobs":[]}`, code: CodeDescribeInvalid, field: "protocol"},
		{name: "a bad code version", body: `{"protocol":"1.0","sdk":"x","code_version":"","url":null,"workflows":[{"slug":"a"}],"jobs":[]}`, code: CodeDescribeInvalid, field: "code_version"},
		{name: "nothing described", body: head + `"url":null,"workflows":[],"jobs":[]}`, code: CodeDescribeInvalid},
		{name: "a job listed twice", body: head + `"url":null,"workflows":[],"jobs":[{"slug":"a"},{"slug":"a"}]}`, code: CodeDescribeInvalid, field: "jobs[1].slug"},
		{name: "a job slug with a slash", body: head + `"url":null,"workflows":[],"jobs":[{"slug":"a/b"}]}`, code: CodeDescribeInvalid, field: "jobs[0].slug"},
		{name: "a schedule without the mark of code", body: head + `"url":null,"workflows":[],"jobs":[{"slug":"a","schedules":[{"name":"nightly","cron":"0 3 * * *"}]}]}`, code: CodeDescribeInvalid, field: "jobs[0].schedules[0].name"},
		{name: "a schedule listed twice", body: head + `"url":null,"jobs":[],"workflows":[{"slug":"a","schedules":[{"name":"code:n","cron":"0 3 * * *"},{"name":"code:n","cron":"0 4 * * *"}]}]}`, code: CodeDescribeInvalid, field: "workflows[0].schedules[1].name"},
		{name: "a schedule with a bad cron", body: head + `"url":null,"workflows":[],"jobs":[{"slug":"a"},{"slug":"b","schedules":[{"name":"code:n","cron":"often"}]}]}`, code: CodeDescribeInvalid, field: "jobs[1].schedules[0]"},
		{name: "a setting of another type", body: head + `"url":null,"workflows":[],"jobs":[{"slug":"a","max_attempts":"five"}]}`, code: CodeDescribeInvalid},
		{name: "a per-build URL with credentials", body: head + `"url":"https://u:p@x.example/","workflows":[{"slug":"a"}],"jobs":[]}`, code: CodeDescribeInvalid, field: "per_build_url"},
		{name: "a per-build URL the guard refuses", body: head + `"url":"http://169.254.169.254/","workflows":[{"slug":"a"}],"jobs":[]}`, code: CodeSSRFBlocked, field: "per_build_url"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			_, err := describeService().parseDescription(t.Context(), []byte(c.body))
			refusal, ok := errors.AsType[*Error](err)
			require.True(t, ok, "%v", err)
			assert.Equal(t, c.code, refusal.Code, refusal.Message)
			assert.Equal(t, c.field, refusal.Field)
		})
	}

	t.Run("a description", func(t *testing.T) {
		t.Parallel()
		desc, err := describeService().parseDescription(t.Context(), []byte(head+
			`"url":"https://app-3f9c2ab.example.com/api/strait","workflows":[{"slug":"send","input_schema":null}],`+
			`"jobs":[{"slug":"resize","input_schema":{"type":"object"},"result_schema":null}]}`))
		require.NoError(t, err)
		assert.Equal(t, "@strait/ts", desc.SDKName)
		assert.Equal(t, "0.7.0", desc.SDKVersion)
		assert.Equal(t, "https://app-3f9c2ab.example.com/api/strait", desc.PerBuildURL)
		require.Len(t, desc.Workflows, 1)
		assert.Nil(t, desc.Workflows[0].InputSchema, "null is no schema")
		require.Len(t, desc.Jobs, 1)
		assert.JSONEq(t, `{"type":"object"}`, string(desc.Jobs[0].InputSchema))
		assert.Nil(t, desc.Jobs[0].ResultSchema)
	})
	// SDK-160, SDK-161: settings and schedules are read as the code sets them, and a schedule has its defaults.
	t.Run("settings and schedules", func(t *testing.T) {
		t.Parallel()
		desc, err := describeService().parseDescription(t.Context(), []byte(head+`"url":null,`+
			`"workflows":[{"slug":"send","schedules":[{"name":"code:weekly","cron":"0 9 * * 1","timezone":"Europe/Lisbon","overlap_policy":"skip","payload":{"a":1}}]}],`+
			`"jobs":[{"slug":"resize","max_attempts":5,"rate_limit_max":0,"retry_policy":null,"schedules":[{"name":"code:nightly","cron":"0 3 * * *","payload":null}]}]}`))
		require.NoError(t, err)
		require.Len(t, desc.Jobs, 1)
		assert.Equal(t, JobSettings{MaxAttempts: new(5), RateLimitMax: new(0)}, desc.Jobs[0].Settings, "0 is a setting, null and absent are none")
		assert.Equal(t, []DescribedSchedule{
			{Field: "jobs[0].schedules[0]", TargetSlug: "resize", Schedule: domain.Schedule{
				TargetKind: domain.ScheduleTargetJob, Name: "code:nightly", Cron: "0 3 * * *", OverlapPolicy: domain.OverlapPolicyAllow,
			}},
			{Field: "workflows[0].schedules[0]", TargetSlug: "send", Schedule: domain.Schedule{
				TargetKind: domain.ScheduleTargetWorkflow, Name: "code:weekly", Cron: "0 9 * * 1", Timezone: "Europe/Lisbon",
				OverlapPolicy: domain.OverlapPolicySkip, Payload: json.RawMessage(`{"a":1}`),
			}},
		}, desc.Schedules)
	})
}
